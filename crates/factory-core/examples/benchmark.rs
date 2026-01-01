//! Benchmark example for factory-core simulation.
//!
//! Outputs Chrome tracing JSON for performance profiling.
//!
//! ## Usage
//!
//! ```bash
//! cargo run --release --example benchmark -- --producers 50 --layers 10 --ticks 1000
//! ```
//!
//! Output file: `factory_benchmark.json`
//!
//! View in Chrome: `chrome://tracing` or https://ui.perfetto.dev

use std::env;
use std::time::Instant;

use tracing_chrome::{ChromeLayerBuilder, TraceStyle};
use tracing_subscriber::prelude::*;

use factory_core::execution::BufferedNodeId;
use factory_core::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage,
};
use factory_core::power::{ConstantGeneratorConfig, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_types::StorageId;
use factory_types::{ITEM_SIZE, ItemBatch, ItemType, SegmentId, Ticks};

// === Configuration ===

const PRODUCER_CYCLE_TICKS: Ticks = 10;
const PROCESSOR_CYCLE_TICKS: Ticks = 10;
const ENDGAME_CYCLE_TICKS: Ticks = 15;
const ENERGY_PER_TICK: u64 = 100;
const BELT_LENGTH: u32 = ITEM_SIZE * 30;

struct BenchmarkConfig {
    num_producers: usize,
    num_layers: usize,
    num_ticks: u64,
    thread_count: usize,
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            num_producers: 50,
            num_layers: 10,
            num_ticks: 1000,
            thread_count: 4,
        }
    }
}

fn parse_args() -> BenchmarkConfig {
    let mut config = BenchmarkConfig::default();
    let args: Vec<String> = env::args().collect();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--producers" | "-p" => {
                i += 1;
                if i < args.len() {
                    config.num_producers = args[i].parse().unwrap_or(config.num_producers);
                }
            }
            "--layers" | "-l" => {
                i += 1;
                if i < args.len() {
                    config.num_layers = args[i].parse().unwrap_or(config.num_layers);
                }
            }
            "--ticks" | "-t" => {
                i += 1;
                if i < args.len() {
                    config.num_ticks = args[i].parse().unwrap_or(config.num_ticks);
                }
            }
            "--threads" | "-j" => {
                i += 1;
                if i < args.len() {
                    config.thread_count = args[i].parse().unwrap_or(config.thread_count);
                }
            }
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            _ => {}
        }
        i += 1;
    }
    config
}

fn print_help() {
    eprintln!("Factory Benchmark");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("    cargo run --release --example benchmark -- [OPTIONS]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("    -p, --producers <N>  Number of parallel pipelines (default: 50)");
    eprintln!("    -l, --layers <N>     Processing layers per pipeline (default: 10)");
    eprintln!("    -t, --ticks <N>      Simulation duration in ticks (default: 1000)");
    eprintln!("    -j, --threads <N>    Worker threads (default: 4)");
    eprintln!("    -h, --help           Print help");
    eprintln!();
    eprintln!("ENVIRONMENT:");
    eprintln!("    RUST_LOG=trace       Enable component-level spans (factory_run, belt_run)");
    eprintln!();
    eprintln!("TIPS:");
    eprintln!("    For clean traces with proper nesting, use -j 1 (sequential execution).");
    eprintln!("    Parallel execution creates separate trace threads that don't nest properly.");
}

// === Factory Creation ===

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

// === Segment Building ===

fn build_linear_pipeline_segment(
    segment_id: SegmentId,
    item_type_offset: ItemType,
    network_id: factory_core::power::PowerNetworkId,
    num_producers: usize,
    num_layers: usize,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create parallel pipelines
    for pipeline_idx in 0..num_producers {
        // Layer 0: Producer
        let layer0_item = item_type_offset + (pipeline_idx * 100) as ItemType;
        create_producer(&mut factory_arrays, layer0_item, network_id);

        // Layers 1-N: Processors in a linear chain
        for layer in 1..=num_layers {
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

    let total_belts = num_producers * (num_layers + 1);

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    // One storage per pipeline to capture items
    let storages: Vec<Storage> = (0..num_producers)
        .map(|_| Storage::new(10000, u16::MAX))
        .collect();

    // Create edges - linear connections within each pipeline
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    for pipeline_idx in 0..num_producers {
        let pipeline_start = pipeline_idx * (num_layers + 1);

        // Connect producer to first processor, then each processor to the next
        for layer in 0..num_layers {
            let src_factory_id = FactoryId::new((pipeline_start + layer) as u32, 0);
            let dst_factory_id = FactoryId::new((pipeline_start + layer + 1) as u32, 0);

            edges.push(GraphEdge::new(
                BeltId::new(belt_idx, 0),
                GraphConnectionHandle::new(
                    GraphNode::Factory(src_factory_id),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Factory(dst_factory_id),
                    GraphConnectionKind::Input,
                    0,
                ),
            ));
            belt_idx += 1;
        }

        // Connect last factory to storage
        let last_factory_id = FactoryId::new((pipeline_start + num_layers) as u32, 0);
        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(last_factory_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(pipeline_idx as u32, 0)),
                GraphConnectionKind::Input,
                0,
            ),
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

fn build_merging_segment(
    segment_id: SegmentId,
    network_id: factory_core::power::PowerNetworkId,
    num_producers: usize,
    num_layers: usize,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create merger factories (one for each item type from segments 1 and 2)
    let merger_item_base = 30000 as ItemType;
    for i in 0..num_producers {
        let seg1_input_item = 10000 + (i * 100 + num_layers) as ItemType;
        let seg2_input_item = 20000 + (i * 100 + num_layers) as ItemType;
        create_multi_input_processor(
            &mut factory_arrays,
            &[seg1_input_item, seg2_input_item],
            &[1, 1],
            merger_item_base + i as ItemType,
            1,
            PROCESSOR_CYCLE_TICKS,
            network_id,
        );
    }

    // Create reduction layer: 5 factories, each taking 10 inputs
    let reduction_item_base = 40000 as ItemType;
    let reduction_count = num_producers.div_ceil(10);
    for i in 0..reduction_count {
        let inputs_start = i * 10;
        let inputs_end = (inputs_start + 10).min(num_producers);
        let inputs: Vec<ItemType> = (inputs_start..inputs_end)
            .map(|j| merger_item_base + j as ItemType)
            .collect();
        let input_quantities = vec![1; inputs.len()];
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

    // Final factory: takes all reduction outputs
    let final_inputs: Vec<ItemType> = (0..reduction_count)
        .map(|i| reduction_item_base + i as ItemType)
        .collect();
    let final_output = 50000 as ItemType;
    let final_input_quantities = vec![1; final_inputs.len()];
    create_multi_input_processor(
        &mut factory_arrays,
        &final_inputs,
        &final_input_quantities,
        final_output,
        1,
        ENDGAME_CYCLE_TICKS,
        network_id,
    );

    // Belts: mergers to reduction + reduction to final + final to storage
    let total_belts = num_producers + reduction_count + 1;

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    let storage = Storage::new(10000, u16::MAX);

    // Create edges
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    // Connect mergers to reduction layer
    let reduction_start_idx = num_producers;
    for i in 0..num_producers {
        let merger_id = FactoryId::new(i as u32, 0);
        let reduction_idx = i / 10;
        let input_idx = i % 10;
        let reduction_id = FactoryId::new((reduction_start_idx + reduction_idx) as u32, 0);

        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(merger_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(reduction_id),
                GraphConnectionKind::Input,
                input_idx,
            ),
        ));
        belt_idx += 1;
    }

    // Connect reduction layer to final factory
    let final_factory_id = FactoryId::new((reduction_start_idx + reduction_count) as u32, 0);
    for i in 0..reduction_count {
        let reduction_id = FactoryId::new((reduction_start_idx + i) as u32, 0);
        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(reduction_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(final_factory_id),
                GraphConnectionKind::Input,
                i,
            ),
        ));
        belt_idx += 1;
    }

    // Connect final factory to storage
    edges.push(GraphEdge::new(
        BeltId::new(belt_idx, 0),
        GraphConnectionHandle::new(
            GraphNode::Factory(final_factory_id),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Storage(StorageId::new(0, 0)),
            GraphConnectionKind::Input,
            0,
        ),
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

fn create_segment_power_network(num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required_power = (num_factories as u64) * ENERGY_PER_TICK;
    let with_headroom = (required_power as f64 * 1.2) as u64;

    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: with_headroom,
    });
    network
}

// === Statistics ===

struct BenchmarkStats {
    total_items: u32,
    seg1_items: u32,
    seg2_items: u32,
    seg3_items: u32,
}

fn collect_stats(
    world: &World,
    seg_ids: [SegmentId; 3],
    seg1_factories: usize,
    seg2_factories: usize,
) -> BenchmarkStats {
    let seg1 = world.segment(seg_ids[0]).unwrap();
    let seg1_guard = seg1.lock().unwrap();
    let seg1_belt_items: u32 = seg1_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let seg1_factory_outputs: u32 = (0..seg1_factories)
        .map(|i| {
            seg1_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg1_storage_items: u32 = seg1_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();
    let seg1_items = seg1_belt_items + seg1_factory_outputs + seg1_storage_items;

    let seg2 = world.segment(seg_ids[1]).unwrap();
    let seg2_guard = seg2.lock().unwrap();
    let seg2_belt_items: u32 = seg2_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let seg2_factory_outputs: u32 = (0..seg2_factories)
        .map(|i| {
            seg2_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg2_storage_items: u32 = seg2_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();
    let seg2_items = seg2_belt_items + seg2_factory_outputs + seg2_storage_items;

    let seg3 = world.segment(seg_ids[2]).unwrap();
    let seg3_guard = seg3.lock().unwrap();
    let seg3_storage_items = seg3_guard.storages()[0].total_item_count();
    let seg3_belt_items: u32 = seg3_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let seg3_factory_count = seg3_guard.factory_arrays().len();
    let seg3_factory_inputs: u32 = (0..seg3_factory_count)
        .map(|i| {
            seg3_guard
                .factory_arrays()
                .input_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg3_factory_outputs: u32 = (0..seg3_factory_count)
        .map(|i| {
            seg3_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg3_items =
        seg3_storage_items + seg3_belt_items + seg3_factory_inputs + seg3_factory_outputs;

    BenchmarkStats {
        total_items: seg1_items + seg2_items + seg3_items,
        seg1_items,
        seg2_items,
        seg3_items,
    }
}

// === Main ===

fn main() {
    let config = parse_args();

    // Set up tracing with Chrome output
    // Use RUST_LOG env var to control level
    // Default: trace in debug builds, info in release builds
    let default_level = if cfg!(debug_assertions) {
        "trace"
    } else {
        "info"
    };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_level));

    let (chrome_layer, _guard) = ChromeLayerBuilder::new()
        .file("factory_benchmark.json")
        .include_args(true)
        .trace_style(TraceStyle::Threaded)
        .build();

    tracing_subscriber::registry()
        .with(filter)
        .with(chrome_layer)
        .init();

    eprintln!("Factory Benchmark");
    eprintln!("=================");
    eprintln!("Producers: {}", config.num_producers);
    eprintln!("Layers: {}", config.num_layers);
    eprintln!("Ticks: {}", config.num_ticks);
    eprintln!("Threads: {}", config.thread_count);
    eprintln!();

    // Calculate factory counts
    let seg1_factories = config.num_producers * (config.num_layers + 1);
    let seg2_factories = config.num_producers * (config.num_layers + 1);
    let reduction_count = config.num_producers.div_ceil(10);
    let seg3_factories = config.num_producers + reduction_count + 1;

    // Build world
    let mut world = World::new_with_threads(config.thread_count);

    // Create power networks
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
    let segment_1 = build_linear_pipeline_segment(
        SegmentId(0),
        10000,
        power_net_1,
        config.num_producers,
        config.num_layers,
    );
    let seg_1_id = world.add_segment(segment_1);

    let segment_2 = build_linear_pipeline_segment(
        SegmentId(1),
        20000,
        power_net_2,
        config.num_producers,
        config.num_layers,
    );
    let seg_2_id = world.add_segment(segment_2);

    let segment_3 = build_merging_segment(
        SegmentId(2),
        power_net_3,
        config.num_producers,
        config.num_layers,
    );
    let seg_3_id = world.add_segment(segment_3);

    // Add cross-segment edges
    for pipeline_idx in 0..config.num_producers {
        let storage_id = factory_types::StorageId::new(pipeline_idx as u32, 0);
        let merger_id = FactoryId::new(pipeline_idx as u32, 0);

        // Segment 1 storage -> Segment 3 merger input 0
        world.connect_segments(
            seg_1_id,
            BufferedNodeId::Storage(storage_id),
            0,
            seg_3_id,
            BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
            0,
        );

        // Segment 2 storage -> Segment 3 merger input 1
        world.connect_segments(
            seg_2_id,
            BufferedNodeId::Storage(storage_id),
            0,
            seg_3_id,
            BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
            1,
        );
    }

    let total_factories = seg1_factories + seg2_factories + seg3_factories;
    let total_belts =
        seg1_factories + seg2_factories + (config.num_producers + reduction_count + 1);

    eprintln!("World built:");
    eprintln!("  Segments: 3");
    eprintln!("  Factories: {}", total_factories);
    eprintln!("  Belts: {}", total_belts);
    eprintln!();

    // Run simulation
    eprintln!("Running {} ticks...", config.num_ticks);
    let start = Instant::now();

    for _ in 0..config.num_ticks {
        world.run();
    }

    let elapsed = start.elapsed();

    // Collect and validate statistics
    let stats = collect_stats(
        &world,
        [seg_1_id, seg_2_id, seg_3_id],
        seg1_factories,
        seg2_factories,
    );

    // Verify assertions
    assert!(
        stats.total_items > 0,
        "No items produced! Check power network and factory configuration."
    );
    assert!(
        stats.seg3_items > 0,
        "No items reached segment 3! Cross-segment edges may not be working."
    );

    // Print results
    eprintln!();
    eprintln!("Results:");
    eprintln!("  Total items: {}", stats.total_items);
    eprintln!("  Segment 1: {}", stats.seg1_items);
    eprintln!("  Segment 2: {}", stats.seg2_items);
    eprintln!("  Segment 3: {}", stats.seg3_items);
    eprintln!();
    eprintln!("Performance:");
    eprintln!("  Elapsed: {:.2} ms", elapsed.as_secs_f64() * 1000.0);
    eprintln!(
        "  Throughput: {:.2} ticks/sec",
        config.num_ticks as f64 / elapsed.as_secs_f64()
    );

    // Print aggregated batch execution metrics
    print_batch_metrics(&world, &[seg_1_id, seg_2_id, seg_3_id]);

    eprintln!();
    eprintln!("Trace file: factory_benchmark.json");
    eprintln!("View in: chrome://tracing or https://ui.perfetto.dev");
}

/// Prints aggregated batch execution metrics from all segments.
fn print_batch_metrics(world: &World, segment_ids: &[SegmentId]) {
    // Aggregate metrics across all segments
    let mut total_simd_uniform = 0u64;
    let mut total_simd_variable = 0u64;
    let mut total_scalar_small = 0u64;
    let mut total_simd_factories = 0u64;
    let mut total_scalar_factories = 0u64;
    let mut total_factories_mid_cycle = 0u64;
    let mut total_factories_completing = 0u64;
    let mut total_factories_starting = 0u64;
    let mut total_factories_no_power = 0u64;
    let mut total_factories_io_blocked = 0u64;
    let mut total_batches_executed = 0u64;
    let mut total_batch_size = 0u64;
    let mut max_batch_size = 0usize;
    let mut total_wake_events = 0u64;

    // Belt batch metrics (for SIMD viability analysis)
    let mut total_belts_can_advance = 0u64;
    let mut total_belts_can_advance_batch_sum = 0u64;
    let mut total_belts_can_advance_invocations = 0u64;
    let mut max_belts_can_advance_batch = 0u64;
    let mut total_belts_timed_wakes = 0u64;
    let mut total_belts_event_wakes = 0u64;
    let mut total_belts_empty = 0u64;
    let mut total_belts_endpoint_run = 0u64;
    let mut total_belts_stalled = 0u64;

    for &seg_id in segment_ids {
        if let Some(seg) = world.segment(seg_id) {
            let guard = seg.lock().unwrap();
            let m = guard.batch_metrics();

            total_simd_uniform += m.simd_uniform_batches;
            total_simd_variable += m.simd_variable_batches;
            total_scalar_small += m.scalar_small_batches;
            total_simd_factories += m.simd_factories_processed;
            total_scalar_factories += m.scalar_factories_processed;
            total_factories_mid_cycle += m.factories_mid_cycle;
            total_factories_completing += m.factories_completing;
            total_factories_starting += m.factories_starting;
            total_factories_no_power += m.factories_no_power;
            total_factories_io_blocked += m.factories_io_blocked;
            total_batches_executed += m.batches_executed;
            total_batch_size += m.total_batch_size;
            max_batch_size = max_batch_size.max(m.max_batch_size);
            total_wake_events += m.wake_events_emitted;

            // Belt metrics
            total_belts_can_advance += m.belts_can_advance;
            total_belts_can_advance_batch_sum += m.belts_can_advance_batch_size_sum;
            total_belts_can_advance_invocations += m.belts_can_advance_batch_invocations;
            max_belts_can_advance_batch =
                max_belts_can_advance_batch.max(m.belts_can_advance_max_batch);
            total_belts_timed_wakes += m.belts_timed_wakes;
            total_belts_event_wakes += m.belts_event_wakes;
            total_belts_empty += m.belts_empty;
            total_belts_endpoint_run += m.belts_endpoint_run;
            total_belts_stalled += m.belts_stalled;
        }
    }

    let avg_batch_size = if total_batches_executed > 0 {
        total_batch_size as f64 / total_batches_executed as f64
    } else {
        0.0
    };

    let total_mid_cycle_batches = total_simd_uniform + total_simd_variable + total_scalar_small;
    let simd_rate = if total_mid_cycle_batches > 0 {
        ((total_simd_uniform + total_simd_variable) as f64 / total_mid_cycle_batches as f64) * 100.0
    } else {
        0.0
    };

    eprintln!();
    eprintln!(
        "Batch Execution Metrics (aggregated across {} segments):",
        segment_ids.len()
    );
    eprintln!("  SIMD Path Selection:");
    eprintln!(
        "    Uniform SIMD batches: {} (same power satisfaction)",
        total_simd_uniform
    );
    eprintln!(
        "    Variable SIMD batches: {} (mixed power)",
        total_simd_variable
    );
    eprintln!("    Scalar batches: {} (<8 factories)", total_scalar_small);
    eprintln!("    SIMD utilization: {:.1}%", simd_rate);
    eprintln!("  Factory Processing:");
    eprintln!("    Via SIMD: {} factories", total_simd_factories);
    eprintln!("    Via scalar: {} factories", total_scalar_factories);
    eprintln!("  Factory Classification:");
    eprintln!("    Mid-cycle: {}", total_factories_mid_cycle);
    eprintln!("    Completing: {}", total_factories_completing);
    eprintln!("    Starting: {}", total_factories_starting);
    eprintln!("    No power: {}", total_factories_no_power);
    eprintln!("    I/O blocked: {}", total_factories_io_blocked);
    eprintln!("  Batching:");
    eprintln!("    Total batches: {}", total_batches_executed);
    eprintln!("    Avg batch size: {:.1}", avg_batch_size);
    eprintln!("    Max batch size: {}", max_batch_size);
    eprintln!("  Wake Events: {}", total_wake_events);

    // Belt batch metrics (for SIMD viability analysis)
    let avg_belts_can_advance_batch = if total_belts_can_advance_invocations > 0 {
        total_belts_can_advance_batch_sum as f64 / total_belts_can_advance_invocations as f64
    } else {
        0.0
    };
    let total_belt_classifications = total_belts_can_advance
        + total_belts_empty
        + total_belts_endpoint_run
        + total_belts_stalled;
    let can_advance_pct = if total_belt_classifications > 0 {
        (total_belts_can_advance as f64 / total_belt_classifications as f64) * 100.0
    } else {
        0.0
    };

    eprintln!();
    eprintln!("Belt SIMD Viability Analysis:");
    eprintln!("  CanAdvanceInternal Batches (SIMD target):");
    eprintln!("    Invocations: {}", total_belts_can_advance_invocations);
    eprintln!("    Total belts processed: {}", total_belts_can_advance);
    eprintln!(
        "    Avg batch size: {:.2} (need >= 8 for SIMD)",
        avg_belts_can_advance_batch
    );
    eprintln!(
        "    Max batch size: {} (burst potential)",
        max_belts_can_advance_batch
    );
    eprintln!("  Belt Classification Distribution:");
    eprintln!(
        "    CanAdvanceInternal: {} ({:.1}%)",
        total_belts_can_advance, can_advance_pct
    );
    eprintln!("    Empty (sleeping): {}", total_belts_empty);
    eprintln!("    NeedsEndpointRun: {}", total_belts_endpoint_run);
    eprintln!("    Stalled: {}", total_belts_stalled);
    eprintln!("  Wake Sources:");
    eprintln!("    Timed wakes: {}", total_belts_timed_wakes);
    eprintln!("    Event wakes: {}", total_belts_event_wakes);

    // SIMD viability verdict
    eprintln!();
    if avg_belts_can_advance_batch >= 8.0 {
        eprintln!("  VERDICT: SIMD likely beneficial (avg batch >= 8)");
    } else if max_belts_can_advance_batch >= 32 {
        eprintln!("  VERDICT: SIMD may help bursts (max batch >= 32, but avg < 8)");
    } else {
        eprintln!("  VERDICT: SIMD unlikely beneficial (avg batch < 8, max < 32)");
    }
}
