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

use factory_core::execution::CompilationMode;
use factory_core::power::{ConstantGeneratorConfig, PowerNetwork, PowerNetworkId};
use factory_core::utils::SegmentBuilder;
use factory_core::utils::builders::FactoryBuilder;
use factory_core::world::{Segment, World};
use factory_types::{ItemType, SegmentId, Ticks};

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

/// Warmup ticks before compilation (run interpreted first to fill pipelines).
/// Pipeline has 6 stages × 30 tick belt transit = 180 ticks minimum for full fill.
const COMPILE_WARMUP_TICKS: u64 = 200;

struct BenchmarkConfig {
    scale_divisor: usize,
    num_ticks: u64,
    thread_count: usize,
    compile_segments: bool,
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            scale_divisor: 10, // 1/10 scale by default
            num_ticks: 1000,
            thread_count: 4,
            compile_segments: false,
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
            "--compile" | "-c" => {
                config.compile_segments = true;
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
    eprintln!("    -c, --compile      Use compiled segment execution (mega-factory mode)");
    eprintln!(
        "                       Runs {} tick warmup first to fill pipelines",
        COMPILE_WARMUP_TICKS
    );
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

fn miner_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    FactoryBuilder::source(IRON_ORE, 1, CYCLE_TICKS)
        .with_power(ENERGY_PER_TICK, network_id)
        .with_buffers(50, 50)
}

fn smelter_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_ORE, 1)], vec![(IRON_INGOT, 1)], CYCLE_TICKS)
        .with_power(ENERGY_PER_TICK, network_id)
        .with_buffers(50, 50)
}

fn plate_constructor_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    // 3 input connections, each receiving 1 ingot from a different smelter
    // Total: 3 ingots → 2 plates
    FactoryBuilder::processor(
        vec![(IRON_INGOT, 1), (IRON_INGOT, 1), (IRON_INGOT, 1)],
        vec![(IRON_PLATE, 2)],
        CYCLE_TICKS,
    )
    .with_power(ENERGY_PER_TICK, network_id)
    .with_buffers(50, 50)
}

fn rod_constructor_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_INGOT, 1)], vec![(IRON_ROD, 1)], CYCLE_TICKS)
        .with_power(ENERGY_PER_TICK, network_id)
        .with_buffers(50, 50)
}

fn screw_constructor_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(IRON_ROD, 1)], vec![(SCREW, 4)], CYCLE_TICKS)
        .with_power(ENERGY_PER_TICK, network_id)
        .with_buffers(50, 50)
}

fn rip_assembler_spec(network_id: PowerNetworkId) -> FactoryBuilder {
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
    .with_power(ENERGY_PER_TICK * 2, network_id)
    .with_buffers(50, 50)
}

fn mf_assembler_spec(network_id: PowerNetworkId) -> FactoryBuilder {
    // 3 RIP inputs (1 RIP each from 3 RIP assemblers = 3 RIP)
    // 12 rod inputs (1 rod each from 12 rod constructors = 12 rods)
    // Total: 3 RIP + 12 rods → 2 MF
    let mut inputs = vec![(REINFORCED_IRON_PLATE, 1); 3];
    inputs.extend(vec![(IRON_ROD, 1); 12]);

    FactoryBuilder::processor(inputs, vec![(MODULAR_FRAME, 2)], CYCLE_TICKS)
        .with_power(ENERGY_PER_TICK * 2, network_id)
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
    network_id: PowerNetworkId,
    scale_divisor: usize,
) -> Segment {
    use factory_core::utils::RouterConnectionKind;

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
        .factories(num_miners, miner_spec(network_id))
        // Stage 2: Smelters (indices num_miners..num_miners+num_smelters)
        .factories(num_smelters, smelter_spec(network_id))
        // Stage 3: Plate and Rod Constructors
        .factories(num_plate_const, plate_constructor_spec(network_id))
        .factories(num_rod_const, rod_constructor_spec(network_id))
        // Stage 4: Screw Constructors
        .factories(num_screw_const, screw_constructor_spec(network_id))
        // Stage 5: RIP Assemblers
        .factories(num_rip_assemblers, rip_assembler_spec(network_id))
        // Stage 6: MF Assemblers
        .factories(num_mf_assemblers, mf_assembler_spec(network_id))
        // Stage 7: Storage
        .storage(100000);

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
        builder = builder.connect_factory_to_router(
            smelter_idx,
            router_ingot_to_plates,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect plates router to all plate constructor inputs (3 inputs each)
    for &plate_idx in &plate_constructors {
        for _input_idx in 0..3 {
            builder = builder.connect_router_to_factory(
                router_ingot_to_plates,
                RouterConnectionKind::RrOutput,
                plate_idx,
            );
        }
    }

    // Connect remaining smelters to ingot→rods router (Router 1)
    for &smelter_idx in smelters.iter().skip(smelters_for_plates) {
        builder = builder.connect_factory_to_router(
            smelter_idx,
            router_ingot_to_rods,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect rods router to all rod constructor inputs
    for &rod_idx in &rod_constructors {
        builder = builder.connect_router_to_factory(
            router_ingot_to_rods,
            RouterConnectionKind::RrOutput,
            rod_idx,
        );
    }

    // === Router 2 & 3: Rod Constructors → Screw Constructors / MF Assemblers ===
    // Split rod constructors between two routers based on consumption
    let rods_for_screws = num_screw_const;
    let rods_for_mf = num_mf_assemblers * 12;
    let total_rods = rods_for_screws + rods_for_mf;
    let rod_const_for_screws = (num_rod_const * rods_for_screws) / total_rods.max(1);

    // Connect first batch of rod constructors to rod→screws router (Router 2)
    for &rod_idx in rod_constructors.iter().take(rod_const_for_screws) {
        builder = builder.connect_factory_to_router(
            rod_idx,
            router_rods_to_screws,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect screws router to all screw constructor inputs
    for &screw_idx in &screw_constructors {
        builder = builder.connect_router_to_factory(
            router_rods_to_screws,
            RouterConnectionKind::RrOutput,
            screw_idx,
        );
    }

    // Connect remaining rod constructors to rod→MF router (Router 3)
    for &rod_idx in rod_constructors.iter().skip(rod_const_for_screws) {
        builder = builder.connect_factory_to_router(
            rod_idx,
            router_rods_to_mf,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect MF rod router to MF assembler rod inputs (12 inputs each, indices 3..15)
    for &mf_idx in &mf_assemblers {
        for input_idx in 3..15 {
            builder = builder.connect_router_to_factory_input(
                router_rods_to_mf,
                RouterConnectionKind::RrOutput,
                mf_idx,
                input_idx,
            );
        }
    }

    // === Router 4: Plate Constructors → RIP Assemblers ===
    // Connect all plate constructors to plates router
    for &plate_idx in &plate_constructors {
        builder = builder.connect_factory_to_router(
            plate_idx,
            router_plates_to_rip,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect plates router to RIP assembler plate inputs (3 inputs each, indices 0,1,2)
    for &rip_idx in &rip_assemblers {
        for _input_idx in 0..3 {
            builder = builder.connect_router_to_factory(
                router_plates_to_rip,
                RouterConnectionKind::RrOutput,
                rip_idx,
            );
        }
    }

    // === Router 5: Screw Constructors → RIP Assemblers ===
    // Connect all screw constructors to screws router
    for &screw_idx in &screw_constructors {
        builder = builder.connect_factory_to_router(
            screw_idx,
            router_screws_to_rip,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect screws router to RIP assembler screw inputs (3 inputs each, indices 3,4,5)
    for &rip_idx in &rip_assemblers {
        for _input_offset in 0..3 {
            builder = builder.connect_router_to_factory(
                router_screws_to_rip,
                RouterConnectionKind::RrOutput,
                rip_idx,
            );
        }
    }

    // === Router 6: RIP Assemblers → MF Assemblers ===
    // Connect all RIP assemblers to RIP router
    for &rip_idx in &rip_assemblers {
        builder = builder.connect_factory_to_router(
            rip_idx,
            router_rip_to_mf,
            RouterConnectionKind::RrInput,
        );
    }

    // Connect RIP router to MF assembler RIP inputs (3 inputs each, indices 0,1,2)
    for &mf_idx in &mf_assemblers {
        for input_idx in 0..3 {
            builder = builder.connect_router_to_factory_input(
                router_rip_to_mf,
                RouterConnectionKind::RrOutput,
                mf_idx,
                input_idx,
            );
        }
    }

    // === Connect MF assemblers to storage ===
    for &mf_idx in &mf_assemblers {
        builder = builder.connect_factory_to_storage(mf_idx, storage_idx);
    }

    builder.build()
}

// === Power Network ===

fn create_power_network(total_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    // Assume average 1.5x energy per factory (some are 2x for assemblers)
    let required_power = (total_factories as u64) * ENERGY_PER_TICK * 3 / 2;
    let with_headroom = (required_power as f64 * 1.2) as u64;

    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: with_headroom,
    });
    network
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

    let mode_str = if config.compile_segments {
        format!("compiled ({} tick warmup)", COMPILE_WARMUP_TICKS)
    } else {
        "interpreted".to_string()
    };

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
    eprintln!("Execution: {}", mode_str);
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

    // Create power network
    let network_id = world.add_power_network(create_power_network(total_factories));

    // Build and add segments (compile after warmup if needed)
    let mut segment_ids = Vec::new();

    for i in 0..NUM_SEGMENTS {
        let segment = build_segment(SegmentId(i), network_id, config.scale_divisor);
        let seg_id = world.add_segment(segment);
        segment_ids.push(seg_id);
    }

    let start = Instant::now();

    // Warmup phase: run interpreted to fill pipelines, then compile
    if config.compile_segments {
        eprintln!(
            "World built. Warming up for {} ticks (interpreted)...",
            COMPILE_WARMUP_TICKS
        );
        for _ in 0..COMPILE_WARMUP_TICKS {
            world.run();
        }

        // Now compile segments
        eprintln!("Compiling segments...");
        for (i, &seg_id) in segment_ids.iter().enumerate() {
            if let Some(seg) = world.segment(seg_id) {
                let mut guard = seg.lock().unwrap();
                if let Err(e) = guard.compile(CompilationMode::Soft) {
                    eprintln!("Failed to compile segment {} after warmup: {:?}", i, e);
                    std::process::exit(1);
                }

                // Debug: print compiled state info for first segment
                if i == 0
                    && let Some(compiled) = guard.compiled_state()
                {
                    eprintln!("Compiled segment 0:");
                    eprintln!("  Source factories: {}", compiled.source_factory_ids.len());
                    eprintln!("  Exit factories: {}", compiled.exit_factory_ids.len());
                    eprintln!(
                        "  Entry zone layers: 0..{} ({} layers)",
                        compiled.entry_zone_end, compiled.entry_zone_end
                    );
                    eprintln!(
                        "  Exit zone layers: {}..{} ({} layers)",
                        compiled.exit_zone_start,
                        guard.batch_schedule().layers.len(),
                        guard.batch_schedule().layers.len() - compiled.exit_zone_start
                    );
                    eprintln!("  Total layers: {}", guard.batch_schedule().layers.len());
                }
            }
        }
    } else {
        eprintln!("World built.");
    }

    let remaining_ticks = if config.compile_segments {
        config.num_ticks.saturating_sub(COMPILE_WARMUP_TICKS)
    } else {
        config.num_ticks
    };

    eprintln!("Running {} ticks...", remaining_ticks);
    for _ in 0..remaining_ticks {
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
        if config.compile_segments {
            eprintln!(
                "Note: Compiled mode skips belt/edge processing, so items don't flow to storage."
            );
            eprintln!(
                "      This benchmark demonstrates compilation, not end-to-end production flow."
            );
        } else {
            eprintln!(
                "Warning: No Modular Frames produced after {} ticks. Check factory configuration.",
                config.num_ticks
            );
        }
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
