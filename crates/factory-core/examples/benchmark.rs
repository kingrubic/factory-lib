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
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::FactoryBuilder;
use factory_core::utils::{SegmentBuilder, print_batch_metrics};
use factory_core::world::{Segment, World};
use factory_types::{FactoryId, ItemType, PowerNodeId, SegmentId, SlotLimitConfigId, Ticks};

// === Configuration ===

const PRODUCER_CYCLE_TICKS: Ticks = 10;
const PROCESSOR_CYCLE_TICKS: Ticks = 10;
const ENDGAME_CYCLE_TICKS: Ticks = 15;
const ENERGY_PER_TICK: u64 = 100;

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

// === Factory Specifications ===

fn producer_spec(output_type: ItemType, power_node_id: PowerNodeId) -> FactoryBuilder {
    FactoryBuilder::source(output_type, 1, PRODUCER_CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn linear_processor_spec(
    input_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    power_node_id: PowerNodeId,
) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(input_type, 1)], vec![(output_type, 1)], cycle_ticks)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn multi_input_processor_spec(
    input_types: &[ItemType],
    input_quantities: &[u32],
    output_type: ItemType,
    output_quantity: u32,
    cycle_ticks: Ticks,
    power_node_id: PowerNodeId,
) -> FactoryBuilder {
    let inputs: Vec<(ItemType, u32)> = input_types
        .iter()
        .zip(input_quantities.iter())
        .map(|(&item_type, &quantity)| (item_type, quantity))
        .collect();

    FactoryBuilder::processor(inputs, vec![(output_type, output_quantity)], cycle_ticks)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK * 2)
        .with_buffers(100, 50)
}

// === Segment Building ===

fn build_linear_pipeline_segment(
    segment_id: SegmentId,
    item_type_offset: ItemType,
    power_node_id: PowerNodeId,
    num_producers: usize,
    num_layers: usize,
    cfg: SlotLimitConfigId,
    world: &World,
) -> Segment {
    let mut builder = SegmentBuilder::new().with_id(segment_id);

    // Build all factories for all pipelines
    for pipeline_idx in 0..num_producers {
        let layer0_item = item_type_offset + (pipeline_idx * 100) as ItemType;

        // Layer 0: Producer
        builder = builder.factory(producer_spec(layer0_item, power_node_id));

        // Layers 1-N: Processors in a linear chain
        for layer in 1..=num_layers {
            let input_item = layer0_item + (layer - 1) as ItemType;
            let output_item = layer0_item + layer as ItemType;
            builder = builder.factory(linear_processor_spec(
                input_item,
                output_item,
                PROCESSOR_CYCLE_TICKS,
                power_node_id,
            ));
        }
    }

    // Add storages (one per pipeline)
    for _ in 0..num_producers {
        builder = builder.storage(10000, cfg);
    }

    // Connect factories within each pipeline using connect_chain
    for pipeline_idx in 0..num_producers {
        let pipeline_start = pipeline_idx * (num_layers + 1);
        let pipeline_end = pipeline_start + num_layers + 1;

        // Create a chain of factory indices for this pipeline
        let pipeline_indices: Vec<usize> = (pipeline_start..pipeline_end).collect();

        // Connect the chain (producer -> proc1 -> proc2 -> ... -> procN)
        builder = builder.connect_chain(&pipeline_indices);

        // Connect last factory to its storage
        let last_factory_idx = pipeline_start + num_layers;
        builder = builder.connect_factory_to_storage(last_factory_idx, pipeline_idx);
    }

    builder.build_with_world(world)
}

fn build_merging_segment(
    segment_id: SegmentId,
    power_node_id: PowerNodeId,
    num_producers: usize,
    num_layers: usize,
    cfg: SlotLimitConfigId,
    world: &World,
) -> Segment {
    let mut builder = SegmentBuilder::new().with_id(segment_id);

    // Create merger factories (one for each item type from segments 1 and 2)
    let merger_item_base = 30000 as ItemType;
    for i in 0..num_producers {
        let seg1_input_item = 10000 + (i * 100 + num_layers) as ItemType;
        let seg2_input_item = 20000 + (i * 100 + num_layers) as ItemType;
        builder = builder.factory(multi_input_processor_spec(
            &[seg1_input_item, seg2_input_item],
            &[1, 1],
            merger_item_base + i as ItemType,
            1,
            PROCESSOR_CYCLE_TICKS,
            power_node_id,
        ));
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
        builder = builder.factory(multi_input_processor_spec(
            &inputs,
            &input_quantities,
            reduction_item_base + i as ItemType,
            1,
            ENDGAME_CYCLE_TICKS,
            power_node_id,
        ));
    }

    // Final factory: takes all reduction outputs
    let final_inputs: Vec<ItemType> = (0..reduction_count)
        .map(|i| reduction_item_base + i as ItemType)
        .collect();
    let final_output = 50000 as ItemType;
    let final_input_quantities = vec![1; final_inputs.len()];
    builder = builder.factory(multi_input_processor_spec(
        &final_inputs,
        &final_input_quantities,
        final_output,
        1,
        ENDGAME_CYCLE_TICKS,
        power_node_id,
    ));

    // Add storage
    builder = builder.storage(10000, cfg);

    // Calculate factory indices
    let merger_start = 0;
    let reduction_start = merger_start + num_producers;
    let final_factory_idx = reduction_start + reduction_count;
    let storage_idx = 0;

    // Connect mergers to reduction layer
    for i in 0..num_producers {
        let merger_idx = merger_start + i;
        let reduction_idx = reduction_start + (i / 10);
        let input_idx = i % 10;
        builder = builder.connect_factories(merger_idx, 0, reduction_idx, input_idx);
    }

    // Connect reduction layer to final factory using connect_many_to_one
    let reduction_indices: Vec<usize> =
        (reduction_start..reduction_start + reduction_count).collect();
    builder = builder.connect_many_to_one(&reduction_indices, final_factory_idx);

    // Connect final factory to storage
    builder = builder.connect_factory_to_storage(final_factory_idx, storage_idx);

    builder.build_with_world(world)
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
            let fid = FactoryId::new(i as u32, 0);
            seg1_guard
                .factory_arrays()
                .output_buffer_ids(fid)
                .iter()
                .filter_map(|&buf_id| seg1_guard.connection_buffers().get(buf_id))
                .filter_map(|buf| buf.as_output_item())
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
            let fid = FactoryId::new(i as u32, 0);
            seg2_guard
                .factory_arrays()
                .output_buffer_ids(fid)
                .iter()
                .filter_map(|&buf_id| seg2_guard.connection_buffers().get(buf_id))
                .filter_map(|buf| buf.as_output_item())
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
            let fid = FactoryId::new(i as u32, 0);
            seg3_guard
                .factory_arrays()
                .input_buffer_ids(fid)
                .iter()
                .filter_map(|&buf_id| seg3_guard.connection_buffers().get(buf_id))
                .filter_map(|buf| buf.as_input_item())
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg3_factory_outputs: u32 = (0..seg3_factory_count)
        .map(|i| {
            let fid = FactoryId::new(i as u32, 0);
            seg3_guard
                .factory_arrays()
                .output_buffer_ids(fid)
                .iter()
                .filter_map(|&buf_id| seg3_guard.connection_buffers().get(buf_id))
                .filter_map(|buf| buf.as_output_item())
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

    // Create power nodes and generators
    let power_node_1 = world.add_power_node();
    let network_1 = world
        .network_for_node(power_node_1)
        .expect("power node should have network");
    let seg1_power_requirement = (seg1_factories as u64) * ENERGY_PER_TICK;
    let seg1_power_with_headroom = (seg1_power_requirement as f64 * 1.2) as u64;
    world
        .add_passive_generator(network_1, seg1_power_with_headroom)
        .expect("network should exist");

    let power_node_2 = world.add_power_node();
    let network_2 = world
        .network_for_node(power_node_2)
        .expect("power node should have network");
    let seg2_power_requirement = (seg2_factories as u64) * ENERGY_PER_TICK;
    let seg2_power_with_headroom = (seg2_power_requirement as f64 * 1.2) as u64;
    world
        .add_passive_generator(network_2, seg2_power_with_headroom)
        .expect("network should exist");

    let power_node_3 = world.add_power_node();
    let network_3 = world
        .network_for_node(power_node_3)
        .expect("power node should have network");
    let seg3_power_requirement = (seg3_factories as u64) * (ENERGY_PER_TICK * 2);
    let seg3_power_with_headroom = (seg3_power_requirement as f64 * 1.2) as u64;
    world
        .add_passive_generator(network_3, seg3_power_with_headroom)
        .expect("network should exist");

    // Register slot limit config
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segments
    let segment_1 = build_linear_pipeline_segment(
        SegmentId::new(0, 0),
        10000,
        power_node_1,
        config.num_producers,
        config.num_layers,
        cfg,
        &world,
    );
    let seg_1_id = world.add_segment(segment_1).unwrap();

    let segment_2 = build_linear_pipeline_segment(
        SegmentId::new(1, 0),
        20000,
        power_node_2,
        config.num_producers,
        config.num_layers,
        cfg,
        &world,
    );
    let seg_2_id = world.add_segment(segment_2).unwrap();

    let segment_3 = build_merging_segment(
        SegmentId::new(2, 0),
        power_node_3,
        config.num_producers,
        config.num_layers,
        cfg,
        &world,
    );
    let seg_3_id = world.add_segment(segment_3).unwrap();

    // Add cross-segment edges
    for pipeline_idx in 0..config.num_producers {
        let storage_id = factory_types::StorageId::new(pipeline_idx as u32, 0);
        let merger_id = FactoryId::new(pipeline_idx as u32, 0);

        // Segment 1 storage -> Segment 3 merger input 0
        world
            .connect_segments(
                seg_1_id,
                BufferedNodeId::Storage(storage_id),
                0,
                seg_3_id,
                BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
                0,
            )
            .unwrap();

        // Segment 2 storage -> Segment 3 merger input 1
        world
            .connect_segments(
                seg_2_id,
                BufferedNodeId::Storage(storage_id),
                0,
                seg_3_id,
                BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
                1,
            )
            .unwrap();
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
