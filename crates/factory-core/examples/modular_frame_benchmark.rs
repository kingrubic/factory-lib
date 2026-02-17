//! Modular Frame production benchmark.
//!
//! Models Satisfactory's Modular Frame production chain at scale using
//! router-based splitting at branching points.
//!
//! ## Usage
//!
//! ```bash
//! cargo run --release --example modular_frame_benchmark -- --scale 10 --ticks 1000
//! ```
//!
//! Output file: `modular_frame_benchmark.json`
//!
//! View in Chrome: `chrome://tracing` or https://ui.perfetto.dev

use std::env;
use std::time::Instant;

use tracing_chrome::{ChromeLayerBuilder, TraceStyle};
use tracing_subscriber::prelude::*;

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind};
use factory_core::utils::{SegmentBuilder, print_batch_metrics};
use factory_core::world::{Segment, World};
use factory_types::{ItemType, PowerNodeId, SegmentId, SlotLimitConfigId, Ticks};

// === Item Types ===

const IRON_ORE: ItemType = 1;
const IRON_INGOT: ItemType = 2;
const IRON_PLATE: ItemType = 3;
const IRON_ROD: ItemType = 4;
const SCREW: ItemType = 5;
const REINFORCED_IRON_PLATE: ItemType = 6;
const MODULAR_FRAME: ItemType = 7;

// === Recipe Constants ===

const CYCLE_TICKS: Ticks = 10;
const ENERGY_PER_TICK: u64 = 100;
const NUM_SEGMENTS: usize = 10;

// Base factory counts per segment (at scale_divisor = 1)
const MINERS_PER_SEGMENT: usize = 1440;
const SMELTERS_PER_SEGMENT: usize = 1440;
const PLATE_CONST_PER_SEGMENT: usize = 270;
const ROD_CONST_PER_SEGMENT: usize = 630;
const SCREW_CONST_PER_SEGMENT: usize = 270;
const RIP_ASSEMBLERS_PER_SEGMENT: usize = 90;
const MF_ASSEMBLERS_PER_SEGMENT: usize = 30;

// === Configuration ===

struct BenchmarkConfig {
    scale_divisor: usize,
    num_ticks: u64,
    thread_count: usize,
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            scale_divisor: 10, // 1/10 scale by default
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
            "--scale" | "-s" => {
                i += 1;
                if i < args.len() {
                    config.scale_divisor = args[i].parse().unwrap_or(config.scale_divisor);
                    // Cap at maximum scale of 30 to ensure enough factories per stage
                    if config.scale_divisor > 30 {
                        eprintln!(
                            "Warning: Scale {} is too high. Using maximum scale of 30.",
                            config.scale_divisor
                        );
                        eprintln!(
                            "         At high scales, there aren't enough factories to make unique connections."
                        );
                        config.scale_divisor = 30;
                    }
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
    eprintln!("Modular Frame Benchmark");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("    cargo run --release --example modular_frame_benchmark -- [OPTIONS]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("    -s, --scale <N>    Scale divisor (default: 10, 1=full ~41k factories, max 30)");
    eprintln!("    -t, --ticks <N>    Simulation duration in ticks (default: 1000)");
    eprintln!("    -j, --threads <N>  Worker threads (default: 4)");
    eprintln!("    -h, --help         Print help");
    eprintln!();
    eprintln!("PRODUCTION CHAIN:");
    eprintln!("    Miners -> Smelters -> Iron Plates + Iron Rods");
    eprintln!("                          |            |");
    eprintln!("                          v            +-> Screws");
    eprintln!("                          |            |       |");
    eprintln!("                          +------------+-------+");
    eprintln!("                                       |");
    eprintln!("                                       v");
    eprintln!("                          Reinforced Iron Plates");
    eprintln!("                                       |");
    eprintln!("                                       v");
    eprintln!("                               Modular Frames");
}

// === Factory Specifications ===

fn miner_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    FactoryBuilder::source(IRON_ORE, 1, CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn smelter_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_ORE, 1)], vec![(IRON_INGOT, 1)], CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn plate_constructor_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    // 3 input connections, each receiving 1 ingot from a different smelter
    // Total: 3 ingots → 2 plates
    FactoryBuilder::processor(
        vec![(IRON_INGOT, 1), (IRON_INGOT, 1), (IRON_INGOT, 1)],
        vec![(IRON_PLATE, 2)],
        CYCLE_TICKS,
    )
    .with_power_consumer(power_node_id, ENERGY_PER_TICK)
    .with_buffers(50, 50)
}

fn rod_constructor_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_INGOT, 1)], vec![(IRON_ROD, 1)], CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn screw_constructor_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_ROD, 1)], vec![(SCREW, 4)], CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .with_buffers(50, 50)
}

fn rip_assembler_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    // 3 plate inputs (2 plates each from 3 plate constructors = 6 plates)
    // 3 screw inputs (4 screws each from 3 screw constructors = 12 screws)
    // Total: 6 plates + 12 screws → 1 RIP
    FactoryBuilder::processor(
        vec![
            (IRON_PLATE, 2),
            (IRON_PLATE, 2),
            (IRON_PLATE, 2),
            (SCREW, 4),
            (SCREW, 4),
            (SCREW, 4),
        ],
        vec![(REINFORCED_IRON_PLATE, 1)],
        CYCLE_TICKS,
    )
    .with_power_consumer(power_node_id, ENERGY_PER_TICK * 2)
    .with_buffers(50, 50)
}

fn mf_assembler_spec(power_node_id: PowerNodeId) -> FactoryBuilder {
    // 3 RIP inputs (1 RIP each from 3 RIP assemblers = 3 RIP)
    // 12 rod inputs (1 rod each from 12 rod constructors = 12 rods)
    // Total: 3 RIP + 12 rods → 2 MF
    let mut inputs = vec![(REINFORCED_IRON_PLATE, 1); 3];
    inputs.extend(vec![(IRON_ROD, 1); 12]);

    FactoryBuilder::processor(inputs, vec![(MODULAR_FRAME, 2)], CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK * 2)
        .with_buffers(50, 50)
}

// === Segment Building ===

/// Scaled count helper - ensures at least 1
fn scaled(base: usize, divisor: usize) -> usize {
    (base / divisor).max(1)
}

/// Build a complete production chain segment using SegmentBuilder with routers.
///
/// The segment uses routers at each merge/split point for proper load balancing:
/// - Router 0: Smelters → Plate Constructors (ingot distribution)
/// - Router 1: Smelters → Rod Constructors (ingot distribution)
/// - Router 2: Rod Constructors → Screw Constructors (rod distribution)
/// - Router 3: Rod Constructors → MF Assemblers (rod distribution)
/// - Router 4: Plate Constructors → RIP Assemblers (plate distribution)
/// - Router 5: Screw Constructors → RIP Assemblers (screw distribution)
/// - Router 6: RIP Assemblers → MF Assemblers (RIP distribution)
fn build_segment(
    segment_id: SegmentId,
    power_node_id: PowerNodeId,
    scale_divisor: usize,
    cfg: SlotLimitConfigId,
    world: &World,
) -> Segment {
    // Calculate scaled counts
    let num_miners = scaled(MINERS_PER_SEGMENT, scale_divisor);
    let num_smelters = scaled(SMELTERS_PER_SEGMENT, scale_divisor);
    let num_plate_const = scaled(PLATE_CONST_PER_SEGMENT, scale_divisor);
    let num_rod_const = scaled(ROD_CONST_PER_SEGMENT, scale_divisor);
    let num_screw_const = scaled(SCREW_CONST_PER_SEGMENT, scale_divisor);
    let num_rip_assemblers = scaled(RIP_ASSEMBLERS_PER_SEGMENT, scale_divisor);
    let num_mf_assemblers = scaled(MF_ASSEMBLERS_PER_SEGMENT, scale_divisor);

    // === Build segment with all factories ===
    let mut builder = SegmentBuilder::new()
        .with_id(segment_id)
        // Stage 1: Miners (indices 0..num_miners)
        .factories(num_miners, miner_spec(power_node_id))
        // Stage 2: Smelters (indices num_miners..num_miners+num_smelters)
        .factories(num_smelters, smelter_spec(power_node_id))
        // Stage 3: Plate and Rod Constructors
        .factories(num_plate_const, plate_constructor_spec(power_node_id))
        .factories(num_rod_const, rod_constructor_spec(power_node_id))
        // Stage 4: Screw Constructors
        .factories(num_screw_const, screw_constructor_spec(power_node_id))
        // Stage 5: RIP Assemblers
        .factories(num_rip_assemblers, rip_assembler_spec(power_node_id))
        // Stage 6: MF Assemblers
        .factories(num_mf_assemblers, mf_assembler_spec(power_node_id))
        // Stage 7: Storage
        .storage(100000, cfg);

    // Calculate factory index ranges
    let miner_start = 0;
    let smelter_start = miner_start + num_miners;
    let plate_start = smelter_start + num_smelters;
    let rod_start = plate_start + num_plate_const;
    let screw_start = rod_start + num_rod_const;
    let rip_start = screw_start + num_screw_const;
    let mf_start = rip_start + num_rip_assemblers;
    let storage_idx = 0;

    // Create factory index vectors for convenience
    let miners: Vec<usize> = (miner_start..miner_start + num_miners).collect();
    let smelters: Vec<usize> = (smelter_start..smelter_start + num_smelters).collect();
    let plate_constructors: Vec<usize> = (plate_start..plate_start + num_plate_const).collect();
    let rod_constructors: Vec<usize> = (rod_start..rod_start + num_rod_const).collect();
    let screw_constructors: Vec<usize> = (screw_start..screw_start + num_screw_const).collect();
    let rip_assemblers: Vec<usize> = (rip_start..rip_start + num_rip_assemblers).collect();
    let mf_assemblers: Vec<usize> = (mf_start..mf_start + num_mf_assemblers).collect();

    // Router indices (allocated sequentially)
    let router_ingot_to_plates = 0;
    let router_ingot_to_rods = 1;
    let router_rods_to_screws = 2;
    let router_rods_to_mf = 3;
    let router_plates_to_rip = 4;
    let router_screws_to_rip = 5;
    let router_rip_to_mf = 6;

    // === Connect miners to smelters 1:1 ===
    builder = builder.connect_pairwise(&miners, &smelters);

    // === Router 0 & 1: Smelters → Plate/Rod Constructors ===
    // Split smelters between two routers based on consumption ratios
    let ingots_for_plates = num_plate_const * 3;
    let ingots_for_rods = num_rod_const;
    let total_ingots = ingots_for_plates + ingots_for_rods;
    let smelters_for_plates = (num_smelters * ingots_for_plates) / total_ingots.max(1);

    // Connect first batch of smelters to ingot→plates router (Router 0)
    for &smelter_idx in smelters.iter().take(smelters_for_plates) {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(smelter_idx),
            router_ingot_to_plates,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect plates router to all plate constructor inputs (3 inputs each)
    for &plate_idx in &plate_constructors {
        for input_idx in 0..3 {
            builder = builder.edge(EdgeSpec::from_router(
                router_ingot_to_plates,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(plate_idx, input_idx),
            ));
        }
    }

    // Connect remaining smelters to ingot→rods router (Router 1)
    for &smelter_idx in smelters.iter().skip(smelters_for_plates) {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(smelter_idx),
            router_ingot_to_rods,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect rods router to all rod constructor inputs
    for &rod_idx in &rod_constructors {
        builder = builder.edge(EdgeSpec::from_router(
            router_ingot_to_rods,
            RouterPortKind::RoundRobin,
            Endpoint::factory(rod_idx),
        ));
    }

    // === Router 2 & 3: Rod Constructors → Screw Constructors / MF Assemblers ===
    // Split rod constructors between two routers based on consumption
    let rods_for_screws = num_screw_const;
    let rods_for_mf = num_mf_assemblers * 12;
    let total_rods = rods_for_screws + rods_for_mf;
    let rod_const_for_screws = (num_rod_const * rods_for_screws) / total_rods.max(1);

    // Connect first batch of rod constructors to rod→screws router (Router 2)
    for &rod_idx in rod_constructors.iter().take(rod_const_for_screws) {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(rod_idx),
            router_rods_to_screws,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect screws router to all screw constructor inputs
    for &screw_idx in &screw_constructors {
        builder = builder.edge(EdgeSpec::from_router(
            router_rods_to_screws,
            RouterPortKind::RoundRobin,
            Endpoint::factory(screw_idx),
        ));
    }

    // Connect remaining rod constructors to rod→MF router (Router 3)
    for &rod_idx in rod_constructors.iter().skip(rod_const_for_screws) {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(rod_idx),
            router_rods_to_mf,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect MF rod router to MF assembler rod inputs (12 inputs each, indices 3..15)
    for &mf_idx in &mf_assemblers {
        for input_idx in 3..15 {
            builder = builder.edge(EdgeSpec::from_router(
                router_rods_to_mf,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(mf_idx, input_idx),
            ));
        }
    }

    // === Router 4: Plate Constructors → RIP Assemblers ===
    // Connect all plate constructors to plates router
    for &plate_idx in &plate_constructors {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(plate_idx),
            router_plates_to_rip,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect plates router to RIP assembler plate inputs (3 inputs each, indices 0,1,2)
    for &rip_idx in &rip_assemblers {
        for input_idx in 0..3 {
            builder = builder.edge(EdgeSpec::from_router(
                router_plates_to_rip,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(rip_idx, input_idx),
            ));
        }
    }

    // === Router 5: Screw Constructors → RIP Assemblers ===
    // Connect all screw constructors to screws router
    for &screw_idx in &screw_constructors {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(screw_idx),
            router_screws_to_rip,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect screws router to RIP assembler screw inputs (3 inputs each, indices 3,4,5)
    for &rip_idx in &rip_assemblers {
        for input_offset in 0..3 {
            builder = builder.edge(EdgeSpec::from_router(
                router_screws_to_rip,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(rip_idx, 3 + input_offset),
            ));
        }
    }

    // === Router 6: RIP Assemblers → MF Assemblers ===
    // Connect all RIP assemblers to RIP router
    for &rip_idx in &rip_assemblers {
        builder = builder.edge(EdgeSpec::to_router(
            Endpoint::factory(rip_idx),
            router_rip_to_mf,
            RouterPortKind::RoundRobin,
        ));
    }

    // Connect RIP router to MF assembler RIP inputs (3 inputs each, indices 0,1,2)
    for &mf_idx in &mf_assemblers {
        for input_idx in 0..3 {
            builder = builder.edge(EdgeSpec::from_router(
                router_rip_to_mf,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(mf_idx, input_idx),
            ));
        }
    }

    // === Connect MF assemblers to storage ===
    for &mf_idx in &mf_assemblers {
        builder = builder.connect_factory_to_storage(mf_idx, storage_idx);
    }

    builder.build_with_world(world)
}

// === Statistics ===

struct BenchmarkStats {
    total_mf_produced: u32,
    items_in_transit: u32,
}

fn collect_stats(world: &World, segment_ids: &[SegmentId]) -> BenchmarkStats {
    let mut total_mf = 0u32;
    let mut items_in_transit = 0u32;

    for &seg_id in segment_ids {
        if let Some(seg) = world.segment(seg_id) {
            let guard = seg.lock().unwrap();

            // Count MF in storage
            for storage in guard.storages() {
                total_mf += storage.total_item_count();
            }

            // Count items on belts
            for belt in guard.belts() {
                items_in_transit += belt.item_count() as u32;
            }
        }
    }

    BenchmarkStats {
        total_mf_produced: total_mf,
        items_in_transit,
    }
}

// === Main ===

fn main() {
    let config = parse_args();

    // Set up tracing with Chrome output
    let default_level = if cfg!(debug_assertions) {
        "trace"
    } else {
        "info"
    };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_level));

    let (chrome_layer, _guard) = ChromeLayerBuilder::new()
        .file("modular_frame_benchmark.json")
        .include_args(true)
        .trace_style(TraceStyle::Threaded)
        .build();

    tracing_subscriber::registry()
        .with(filter)
        .with(chrome_layer)
        .init();

    // Calculate factory counts per segment
    let miners = scaled(MINERS_PER_SEGMENT, config.scale_divisor);
    let smelters = scaled(SMELTERS_PER_SEGMENT, config.scale_divisor);
    let plate_const = scaled(PLATE_CONST_PER_SEGMENT, config.scale_divisor);
    let rod_const = scaled(ROD_CONST_PER_SEGMENT, config.scale_divisor);
    let screw_const = scaled(SCREW_CONST_PER_SEGMENT, config.scale_divisor);
    let rip_assemblers = scaled(RIP_ASSEMBLERS_PER_SEGMENT, config.scale_divisor);
    let mf_assemblers = scaled(MF_ASSEMBLERS_PER_SEGMENT, config.scale_divisor);

    let factories_per_segment =
        miners + smelters + plate_const + rod_const + screw_const + rip_assemblers + mf_assemblers;
    let total_factories = factories_per_segment * NUM_SEGMENTS;

    eprintln!("Modular Frame Benchmark");
    eprintln!("=======================");
    eprintln!("Segments: {} (independent)", NUM_SEGMENTS);
    eprintln!(
        "Scale: 1/{} (~{} factories/segment)",
        config.scale_divisor, factories_per_segment
    );
    eprintln!("Total Factories: {}", total_factories);
    eprintln!("Ticks: {}", config.num_ticks);
    eprintln!("Threads: {}", config.thread_count);
    eprintln!();
    eprintln!("Per-Segment Factories:");
    eprintln!("  Miners: {}", miners);
    eprintln!("  Smelters: {}", smelters);
    eprintln!("  Plate Constructors: {}", plate_const);
    eprintln!("  Rod Constructors: {}", rod_const);
    eprintln!("  Screw Constructors: {}", screw_const);
    eprintln!("  RIP Assemblers: {}", rip_assemblers);
    eprintln!("  MF Assemblers: {}", mf_assemblers);
    eprintln!();

    // Create world
    let mut world = World::new_with_threads(config.thread_count);

    // Create power node and generator
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Assume average 1.5x energy per factory (some are 2x for assemblers)
    let required_power = (total_factories as u64) * ENERGY_PER_TICK * 3 / 2;
    let with_headroom = (required_power as f64 * 1.2) as u64;
    world
        .add_passive_generator(network_id, with_headroom)
        .expect("network should exist");

    // Register slot limit config
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build and add segments
    let mut segment_ids = Vec::new();

    for i in 0..NUM_SEGMENTS {
        let segment = build_segment(
            SegmentId::new(i as u16, 0),
            power_node_id,
            config.scale_divisor,
            cfg,
            &world,
        );
        let seg_id = world.add_segment(segment).unwrap();
        segment_ids.push(seg_id);
    }

    eprintln!("World built.");

    let start = Instant::now();

    eprintln!("Running {} ticks...", config.num_ticks);
    for _ in 0..config.num_ticks {
        world.run();
    }

    let elapsed = start.elapsed();

    // Collect stats
    let stats = collect_stats(&world, &segment_ids);

    // Verify production (only check for longer runs - short runs may not produce output)
    // At full scale, items need to traverse: miner -> smelter -> constructor -> screw/plate -> RIP -> MF
    // That's 7 stages with 10 ticks each = 70 ticks minimum, plus belt transit time
    let min_ticks_for_output = 200;
    if config.num_ticks >= min_ticks_for_output && stats.total_mf_produced == 0 {
        eprintln!(
            "Warning: No Modular Frames produced after {} ticks. Check factory configuration.",
            config.num_ticks
        );
    }

    eprintln!();
    eprintln!("Results:");
    eprintln!(
        "  Modular Frames produced: {} (total across segments)",
        stats.total_mf_produced
    );
    eprintln!("  Items in transit: {}", stats.items_in_transit);
    eprintln!();
    eprintln!("Performance:");
    eprintln!("  Elapsed: {:.2} ms", elapsed.as_secs_f64() * 1000.0);
    eprintln!(
        "  Throughput: {:.2} ticks/sec",
        config.num_ticks as f64 / elapsed.as_secs_f64()
    );

    // Print aggregated batch execution metrics
    print_batch_metrics(&world, &segment_ids);

    eprintln!();
    eprintln!("Trace file: modular_frame_benchmark.json");
    eprintln!("View in: chrome://tracing or https://ui.perfetto.dev");
}
