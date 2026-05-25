//! Priority splitter chain benchmark.
//!
//! Measures TPS impact of priority splitter chains — a linear chain of N routers
//! where each router has 1 priority input, 1 priority output (to next router),
//! and 1 round-robin output (overflow drain).
//!
//! ```text
//! Source ──► R₀ ──pri──► R₁ ──pri──► ... ──pri──► Rₙ₋₁ ──pri──► Sink
//!             └──rr──► Drain₀  └──rr──► Drain₁         └──rr──► Drainₙ₋₁
//! ```
//!
//! ## Usage
//!
//! ```bash
//! cargo run --release --example priority_splitter_benchmark -- --chains 5 --length 10 --ticks 5000
//! ```

use std::env;
use std::time::Instant;

use factory_core::logistics::{SlotLimitConfig, StackSizeConfig};
use factory_core::utils::builders::{EdgeSpec, Endpoint, RouterPortKind, SegmentBuilder};
use factory_core::utils::print_batch_metrics;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{BeltDistance, BeltSpeed, ItemType, SlotLimitConfigId, StorageRef};

const ITEM_A: ItemType = 1;
const BELT_SPEED: BeltSpeed = 128;
const BELT_LEN: BeltDistance = 256;

struct BenchConfig {
    chain_length: usize,
    num_chains: usize,
    num_ticks: u64,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            chain_length: 10,
            num_chains: 1,
            num_ticks: 5000,
        }
    }
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig::default();
    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--length" | "-l" => {
                i += 1;
                if i < args.len() {
                    cfg.chain_length = args[i].parse().unwrap_or(cfg.chain_length).max(1);
                }
            }
            "--chains" | "-c" => {
                i += 1;
                if i < args.len() {
                    cfg.num_chains = args[i].parse().unwrap_or(cfg.num_chains).max(1);
                }
            }
            "--ticks" | "-t" => {
                i += 1;
                if i < args.len() {
                    cfg.num_ticks = args[i].parse().unwrap_or(cfg.num_ticks);
                }
            }
            "--help" | "-h" => {
                eprintln!("Priority Splitter Chain Benchmark");
                eprintln!();
                eprintln!("OPTIONS:");
                eprintln!("    -l, --length <N>  Routers per chain (default: 10)");
                eprintln!("    -c, --chains <N>  Parallel chains per segment (default: 1)");
                eprintln!("    -t, --ticks <N>   Simulation ticks (default: 5000)");
                std::process::exit(0);
            }
            _ => {}
        }
        i += 1;
    }
    cfg
}

/// Builds a segment with `num_chains` independent priority splitter chains,
/// each of `chain_length` routers.
///
/// Per chain:
///   - Storage 0+chain*2: source (pre-filled with items)
///   - Storage 1+chain*2: sink
///   - Drain storages: one per router per chain
///   - Routers: chain_length routers chained via priority output
fn build_chain_segment(
    num_chains: usize,
    chain_length: usize,
    cfg: SlotLimitConfigId,
    universe: &Universe,
    world: factory_types::WorldId,
) -> factory_core::world::Segment {
    let mut builder = SegmentBuilder::new();

    // Track storage indices
    let mut next_storage = 0usize;
    // Track router indices (global across all chains)
    let mut next_router = 0usize;

    for _chain in 0..num_chains {
        // Source and sink storages for this chain
        let source_idx = next_storage;
        builder = builder.storage_with_items(cfg, ITEM_A, 50_000);
        next_storage += 1;

        let sink_idx = next_storage;
        builder = builder.storage(100_000, cfg);
        next_storage += 1;

        // Drain storages (one per router in the chain)
        let drain_start = next_storage;
        for _ in 0..chain_length {
            builder = builder.storage(100_000, cfg);
            next_storage += 1;
        }

        let router_start = next_router;
        next_router += chain_length;

        // Edge: source → first router (priority input)
        builder = builder.edge(
            EdgeSpec::to_router(
                Endpoint::storage(source_idx),
                router_start,
                RouterPortKind::Priority,
            )
            .with_belt(BELT_LEN, BELT_SPEED),
        );

        // Chain routers: router_i priority output → router_{i+1} priority input
        for i in 0..chain_length.saturating_sub(1) {
            builder = builder.edge(
                EdgeSpec::router_to_router(
                    router_start + i,
                    RouterPortKind::Priority,
                    router_start + i + 1,
                    RouterPortKind::Priority,
                )
                .with_belt(BELT_LEN, BELT_SPEED),
            );
        }

        // Edge: last router priority output → sink
        builder = builder.edge(
            EdgeSpec::from_router(
                router_start + chain_length - 1,
                RouterPortKind::Priority,
                Endpoint::storage(sink_idx),
            )
            .with_belt(BELT_LEN, BELT_SPEED),
        );

        // Each router gets an RR overflow output → its drain storage
        for i in 0..chain_length {
            builder = builder.edge(
                EdgeSpec::from_router(
                    router_start + i,
                    RouterPortKind::RoundRobin,
                    Endpoint::storage(drain_start + i),
                )
                .with_belt(BELT_LEN, BELT_SPEED),
            );
        }
    }

    builder.build_for_world(universe, world)
}

fn main() {
    let config = parse_args();

    let total_routers = config.num_chains * config.chain_length;

    eprintln!("Priority Splitter Chain Benchmark");
    eprintln!("=================================");
    eprintln!("Chain length:   {} routers", config.chain_length);
    eprintln!("Parallel chains: {}", config.num_chains);
    eprintln!("Total routers:  {}", total_routers);
    eprintln!("Ticks:          {}", config.num_ticks);
    eprintln!();

    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    universe.set_stack_size_config(StackSizeConfig::new(1));
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = build_chain_segment(
        config.num_chains,
        config.chain_length,
        cfg,
        &universe,
        world,
    );
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Warmup: 100 ticks to fill pipeline
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    eprintln!("Running {} ticks...", config.num_ticks);
    let start = Instant::now();

    for _ in 0..config.num_ticks {
        spatial.tick(&mut universe);
    }

    let elapsed = start.elapsed();

    // Check sink storages for items received
    let mut total_sink_items = 0u64;
    for chain in 0..config.num_chains {
        let sink_storage_id = factory_types::StorageId::new((1 + chain * 2) as u16);
        let count = universe
            .storage_item_count(StorageRef::new(seg_id, sink_storage_id))
            .unwrap_or(0);
        total_sink_items += count as u64;
    }

    eprintln!();
    eprintln!("Results:");
    eprintln!("  Items reached sink: {}", total_sink_items);
    eprintln!();
    eprintln!("Performance:");
    eprintln!("  Elapsed:    {:.2} ms", elapsed.as_secs_f64() * 1000.0);
    eprintln!(
        "  Throughput: {:.1} ticks/sec",
        config.num_ticks as f64 / elapsed.as_secs_f64()
    );
    eprintln!(
        "  Per-tick:   {:.3} ms",
        elapsed.as_secs_f64() * 1000.0 / config.num_ticks as f64
    );

    let seg_ids = [seg_id];
    print_batch_metrics(&universe, &seg_ids);
}
