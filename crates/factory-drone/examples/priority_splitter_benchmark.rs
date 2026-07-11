//! Router wake-handshake benchmark — cost-per-delivered-item twins.
//!
//! Measures per-tick CPU cost AND delivered throughput for router topologies
//! that isolate the wake-handshake regimes, so router cost is comparable
//! per *delivered item* against belt-only and round-robin twins:
//!
//! - `pri-chain`   linear chain of N routers, priority input/output to the
//!   next router + a round-robin overflow drain per router (uncontested
//!   priority — pipelines at ~1/t).
//! - `rr-chain`    same topology, all ports round-robin (splits ~50/50 at
//!   each hop — geometric drain-off, deep hops go idle).
//! - `single-pri`  chain of 1-in/1-out priority routers. Historically the
//!   wake phase-lock regime (each router ran every other tick on 1-item feed
//!   belts); the router post-route self-wake dissolved the lock, so these now
//!   sustain full duty — the mode remains as the regression watchpoint.
//! - `single-rr`   round-robin twin of `single-pri`.
//! - `belt-chain`  chain of storages linked by belts, no routers (baseline).
//! - `contested-pri` N independent convergence cells (P1 -> R{pri->C2,
//!   rr->C1}, P2 -> C2 direct, finite buffers). Historically the
//!   priority-oscillation regime; post-self-wake it matches its twin at full
//!   duty.
//! - `contested-rr`  all-round-robin twin.
//!
//! Defaults to a SINGLE-THREADED universe: the default pool's broadcast
//! barriers cost ~60us/worker/tick regardless of content (see the
//! ThreadPool barrier-overhead issue), which swamps the router signal at
//! this scale. Pass `--threads 0` for auto-detect if you want the
//! embedder-realistic total instead.
//!
//! ```bash
//! cargo run --release --example priority_splitter_benchmark -- --mode all --chains 50 --length 10 --ticks 5000
//! ```

use std::env;
use std::time::Instant;

use factory_core::logistics::{SlotLimitConfig, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_core::world::Universe;
use factory_drone::SpatialSim;
use factory_types::{
    BeltDistance, BeltSpeed, ItemType, SegmentId, SlotLimitConfigId, StorageId, StorageRef,
};

const ITEM_A: ItemType = 1;
const ITEM_Y: ItemType = 2;
const ITEM_Z: ItemType = 3;
const FUEL_1: ItemType = 10;
const FUEL_2: ItemType = 11;
const BELT_SPEED: BeltSpeed = 128;
const FINITE_SLOT_LIMIT: u16 = 64;
const WARMUP_TICKS: u64 = 500;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    PriChain,
    RrChain,
    SinglePri,
    SingleRr,
    BeltChain,
    ContestedPri,
    ContestedRr,
}

impl Mode {
    const ALL: [Mode; 7] = [
        Mode::PriChain,
        Mode::RrChain,
        Mode::SinglePri,
        Mode::SingleRr,
        Mode::BeltChain,
        Mode::ContestedPri,
        Mode::ContestedRr,
    ];

    fn name(self) -> &'static str {
        match self {
            Mode::PriChain => "pri-chain",
            Mode::RrChain => "rr-chain",
            Mode::SinglePri => "single-pri",
            Mode::SingleRr => "single-rr",
            Mode::BeltChain => "belt-chain",
            Mode::ContestedPri => "contested-pri",
            Mode::ContestedRr => "contested-rr",
        }
    }

    fn parse(s: &str) -> Option<Mode> {
        Mode::ALL.into_iter().find(|m| m.name() == s)
    }
}

struct BenchConfig {
    modes: Vec<Mode>,
    chain_length: usize,
    num_chains: usize,
    num_ticks: u64,
    threads: usize,
    /// Chain-mode belt length. 128 (= ITEM_SIZE) is a 1-item belt — the
    /// geometry that phase-locked routers to half duty before the post-route
    /// self-wake; 256 holds 2 items (front-item wakes kept routers at full
    /// duty even pre-fix). Both now measure identically; the knob remains so
    /// the regimes stay separately measurable (see the #62 Phase 0 findings).
    belt_len: BeltDistance,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            modes: vec![Mode::PriChain],
            chain_length: 10,
            num_chains: 1,
            num_ticks: 5000,
            threads: 1,
            belt_len: 256,
        }
    }
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig::default();
    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--mode" | "-m" => {
                i += 1;
                if i < args.len() {
                    if args[i] == "all" {
                        cfg.modes = Mode::ALL.to_vec();
                    } else {
                        cfg.modes = args[i]
                            .split(',')
                            .map(|s| {
                                Mode::parse(s).unwrap_or_else(|| {
                                    eprintln!("unknown mode: {s}");
                                    std::process::exit(1);
                                })
                            })
                            .collect();
                    }
                }
            }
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
            "--threads" => {
                i += 1;
                if i < args.len() {
                    cfg.threads = args[i].parse().unwrap_or(cfg.threads);
                }
            }
            "--belt-len" => {
                i += 1;
                if i < args.len() {
                    cfg.belt_len = args[i].parse().unwrap_or(cfg.belt_len).max(128);
                }
            }
            "--help" | "-h" => {
                eprintln!("Router Wake-Handshake Benchmark");
                eprintln!();
                eprintln!("OPTIONS:");
                eprintln!("    -m, --mode <M>    Comma list or 'all' (default: pri-chain)");
                eprintln!("                      Modes: pri-chain rr-chain single-pri single-rr");
                eprintln!("                             belt-chain contested-pri contested-rr");
                eprintln!("    -l, --length <N>  Routers/hops per chain (default: 10)");
                eprintln!("    -c, --chains <N>  Parallel chains per segment (default: 1)");
                eprintln!("    -t, --ticks <N>   Measured ticks after warmup (default: 5000)");
                eprintln!("        --threads <N> Universe worker threads, 0 = auto (default: 1)");
                eprintln!(
                    "        --belt-len <N> Chain belt length; 128 = 1-item belts (default: 256)"
                );
                std::process::exit(0);
            }
            _ => {}
        }
        i += 1;
    }
    cfg
}

/// Storage indices whose item-count delta over the measured window counts as
/// "delivered" for the mode, plus the built segment topology.
struct BuiltBench {
    builder: SegmentBuilder,
    /// Delivered = sum of these storages' item-count deltas (terminal sinks:
    /// chain sinks, per-router drains, consumer output storages).
    delivered_storages: Vec<usize>,
}

/// Chain of routers: source -> R0 -> ... -> R{len-1} -> sink, each router
/// with an overflow drain. `next_kind` wires the router->router / ->sink
/// ports; drains are always round-robin outputs.
fn build_router_chain(
    num_chains: usize,
    chain_length: usize,
    next_kind: RouterPortKind,
    store_cfg: SlotLimitConfigId,
    belt_len: BeltDistance,
) -> BuiltBench {
    let mut builder = SegmentBuilder::new();
    let mut delivered = Vec::new();
    let mut next_storage = 0usize;
    let mut next_router = 0usize;

    for _ in 0..num_chains {
        let source = next_storage;
        builder = builder.storage_with_items(store_cfg, ITEM_A, 50_000);
        next_storage += 1;
        let sink = next_storage;
        builder = builder.storage(100_000, store_cfg);
        delivered.push(sink);
        next_storage += 1;
        let drain_start = next_storage;
        for _ in 0..chain_length {
            builder = builder.storage(100_000, store_cfg);
            delivered.push(next_storage);
            next_storage += 1;
        }

        let router_start = next_router;
        next_router += chain_length;

        builder = builder.edge(
            EdgeSpec::to_router(Endpoint::storage(source), router_start, next_kind)
                .with_belt(belt_len, BELT_SPEED),
        );
        for i in 0..chain_length.saturating_sub(1) {
            builder = builder.edge(
                EdgeSpec::router_to_router(
                    router_start + i,
                    next_kind,
                    router_start + i + 1,
                    next_kind,
                )
                .with_belt(belt_len, BELT_SPEED),
            );
        }
        builder = builder.edge(
            EdgeSpec::from_router(
                router_start + chain_length - 1,
                next_kind,
                Endpoint::storage(sink),
            )
            .with_belt(belt_len, BELT_SPEED),
        );
        for i in 0..chain_length {
            builder = builder.edge(
                EdgeSpec::from_router(
                    router_start + i,
                    RouterPortKind::RoundRobin,
                    Endpoint::storage(drain_start + i),
                )
                .with_belt(belt_len, BELT_SPEED),
            );
        }
    }
    BuiltBench {
        builder,
        delivered_storages: delivered,
    }
}

/// Chain of 1-in/1-out routers (no drains): the wake phase-lock regime.
fn build_single_output_chain(
    num_chains: usize,
    chain_length: usize,
    kind: RouterPortKind,
    store_cfg: SlotLimitConfigId,
    belt_len: BeltDistance,
) -> BuiltBench {
    let mut builder = SegmentBuilder::new();
    let mut delivered = Vec::new();
    let mut next_storage = 0usize;
    let mut next_router = 0usize;

    for _ in 0..num_chains {
        let source = next_storage;
        builder = builder.storage_with_items(store_cfg, ITEM_A, 50_000);
        next_storage += 1;
        let sink = next_storage;
        builder = builder.storage(100_000, store_cfg);
        delivered.push(sink);
        next_storage += 1;

        let router_start = next_router;
        next_router += chain_length;

        builder = builder.edge(
            EdgeSpec::to_router(Endpoint::storage(source), router_start, kind)
                .with_belt(belt_len, BELT_SPEED),
        );
        for i in 0..chain_length.saturating_sub(1) {
            builder = builder.edge(
                EdgeSpec::router_to_router(router_start + i, kind, router_start + i + 1, kind)
                    .with_belt(belt_len, BELT_SPEED),
            );
        }
        builder = builder.edge(
            EdgeSpec::from_router(
                router_start + chain_length - 1,
                kind,
                Endpoint::storage(sink),
            )
            .with_belt(belt_len, BELT_SPEED),
        );
    }
    BuiltBench {
        builder,
        delivered_storages: delivered,
    }
}

/// Chain of storages linked by belts — the router-free baseline.
fn build_belt_chain(
    num_chains: usize,
    chain_length: usize,
    store_cfg: SlotLimitConfigId,
    belt_len: BeltDistance,
) -> BuiltBench {
    let mut builder = SegmentBuilder::new();
    let mut delivered = Vec::new();
    let mut next_storage = 0usize;

    for _ in 0..num_chains {
        let source = next_storage;
        builder = builder.storage_with_items(store_cfg, ITEM_A, 50_000);
        next_storage += 1;
        let mut prev = source;
        for hop in 0..chain_length {
            let s = next_storage;
            builder = builder.storage(100_000, store_cfg);
            next_storage += 1;
            builder = builder.edge(
                EdgeSpec::new(Endpoint::storage(prev), Endpoint::storage(s))
                    .with_belt(belt_len, BELT_SPEED),
            );
            prev = s;
            if hop == chain_length - 1 {
                delivered.push(s);
            }
        }
    }
    BuiltBench {
        builder,
        delivered_storages: delivered,
    }
}

/// N independent convergence cells (the router_priority_p0 fixture-3
/// consumer form): P1 -> R{`c2_kind`-out -> C2, rr-out -> C1}, P2 -> C2
/// direct. With finite factory-port buffers both twins self-heal to full
/// duty (the win/spill oscillation that once under-fed the priority twin's
/// C1 stopped costing throughput when routers gained the post-route
/// self-wake); the twin pair remains the regression watchpoint for it.
fn build_contested(
    num_cells: usize,
    c2_kind: RouterPortKind,
    store_cfg: SlotLimitConfigId,
    finite_cfg: SlotLimitConfigId,
) -> BuiltBench {
    let mut builder = SegmentBuilder::new();
    let mut delivered = Vec::new();
    let mut next_storage = 0usize;
    let mut next_factory = 0usize;

    for cell in 0..num_cells {
        let p1 = next_factory;
        let p2 = next_factory + 1;
        let c1 = next_factory + 2;
        let c2 = next_factory + 3;
        next_factory += 4;
        // Factories must carry the finite config explicitly: the universe
        // registry's id 0 is pre-seeded UNLIMITED by `Universe::new`, so the
        // builder's id-0 default would silently put the cells in the
        // unlimited (structural-starvation) regime instead of the finite
        // back-pressure regime the contested twins are meant to measure.
        builder = builder
            .factory(
                FactoryBuilder::processor(vec![(FUEL_1, 1)], vec![(ITEM_A, 1)], 1)
                    .with_slot_limit_config(finite_cfg),
            )
            .factory(
                FactoryBuilder::processor(vec![(FUEL_2, 1)], vec![(ITEM_A, 1)], 1)
                    .with_slot_limit_config(finite_cfg),
            )
            .factory(
                FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_Y, 1)], 1)
                    .with_slot_limit_config(finite_cfg),
            )
            .factory(
                FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_Z, 1)], 1)
                    .with_slot_limit_config(finite_cfg),
            );

        let fuel1 = next_storage;
        let fuel2 = next_storage + 1;
        let c1_out = next_storage + 2;
        let c2_out = next_storage + 3;
        next_storage += 4;
        builder = builder
            .storage_with_items(store_cfg, FUEL_1, 60_000)
            .storage_with_items(store_cfg, FUEL_2, 60_000)
            .storage(100_000, store_cfg)
            .storage(100_000, store_cfg);
        delivered.push(c1_out);
        delivered.push(c2_out);

        builder = builder
            .edge(EdgeSpec::storage_to_factory(fuel1, p1, 0))
            .edge(EdgeSpec::storage_to_factory(fuel2, p2, 0))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(p1),
                cell,
                RouterPortKind::Priority,
            ))
            .edge(EdgeSpec::from_router(
                cell,
                c2_kind,
                Endpoint::factory_port(c2, 0),
            ))
            .edge(EdgeSpec::from_router(
                cell,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(c1, 0),
            ))
            .edge(EdgeSpec::new(
                Endpoint::factory(p2),
                Endpoint::factory_port(c2, 0),
            ))
            .connect_factory_to_storage(c1, c1_out)
            .connect_factory_to_storage(c2, c2_out);
    }
    BuiltBench {
        builder,
        delivered_storages: delivered,
    }
}

struct MetricsSnapshot {
    components_executed: u64,
    belts_event_wakes: u64,
    belts_timed_wakes: u64,
    routers_no_work: u64,
}

fn snapshot_metrics(universe: &Universe, seg_id: SegmentId) -> MetricsSnapshot {
    let seg = universe.segment(seg_id).expect("bench segment exists");
    let guard = seg.lock().unwrap();
    let m = guard.batch_metrics();
    MetricsSnapshot {
        components_executed: m.components_executed,
        belts_event_wakes: m.belts_event_wakes,
        belts_timed_wakes: m.belts_timed_wakes,
        routers_no_work: m.routers_no_work,
    }
}

struct ModeResult {
    mode: Mode,
    ms_per_tick: f64,
    delivered: i64,
    items_per_tick: f64,
    ns_per_item: f64,
    event_wakes_per_tick: f64,
    timed_wakes_per_tick: f64,
    components_per_tick: f64,
    router_no_work_per_tick: f64,
}

fn run_mode(mode: Mode, cfg: &BenchConfig) -> ModeResult {
    let mut universe = Universe::new_with_threads(cfg.threads);
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    universe.set_stack_size_config(StackSizeConfig::new(1));

    // Slot-limit config id 0 governs factory ports (builders default to id 0):
    // FINITE for the contested modes (the oscillation regime needs
    // back-pressure), unlimited elsewhere. The `*_unlimited` storage builder
    // helpers register their own unlimited config.
    // `Universe::new` pre-seeds config id 0 as unlimited; these land at 1 and 2.
    let finite_cfg = universe.add_slot_limit_config(SlotLimitConfig::new(FINITE_SLOT_LIMIT));
    let store_cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let built = match mode {
        Mode::PriChain => build_router_chain(
            cfg.num_chains,
            cfg.chain_length,
            RouterPortKind::Priority,
            store_cfg,
            cfg.belt_len,
        ),
        Mode::RrChain => build_router_chain(
            cfg.num_chains,
            cfg.chain_length,
            RouterPortKind::RoundRobin,
            store_cfg,
            cfg.belt_len,
        ),
        Mode::SinglePri => build_single_output_chain(
            cfg.num_chains,
            cfg.chain_length,
            RouterPortKind::Priority,
            store_cfg,
            cfg.belt_len,
        ),
        Mode::SingleRr => build_single_output_chain(
            cfg.num_chains,
            cfg.chain_length,
            RouterPortKind::RoundRobin,
            store_cfg,
            cfg.belt_len,
        ),
        Mode::BeltChain => {
            build_belt_chain(cfg.num_chains, cfg.chain_length, store_cfg, cfg.belt_len)
        }
        Mode::ContestedPri => build_contested(
            cfg.num_chains,
            RouterPortKind::Priority,
            store_cfg,
            finite_cfg,
        ),
        Mode::ContestedRr => build_contested(
            cfg.num_chains,
            RouterPortKind::RoundRobin,
            store_cfg,
            finite_cfg,
        ),
    };

    let segment = built.builder.build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..WARMUP_TICKS {
        spatial.tick(&mut universe);
    }

    let count_delivered = |universe: &Universe| -> i64 {
        built
            .delivered_storages
            .iter()
            .map(|&idx| {
                universe
                    .storage_item_count(StorageRef::new(seg_id, StorageId::new(idx as u16)))
                    .unwrap_or(0) as i64
            })
            .sum()
    };

    let delivered_before = count_delivered(&universe);
    let metrics_before = snapshot_metrics(&universe, seg_id);
    let start = Instant::now();
    for _ in 0..cfg.num_ticks {
        spatial.tick(&mut universe);
    }
    let elapsed = start.elapsed();
    let delivered = count_delivered(&universe) - delivered_before;
    let m = snapshot_metrics(&universe, seg_id);

    let ticks = cfg.num_ticks as f64;
    ModeResult {
        mode,
        ms_per_tick: elapsed.as_secs_f64() * 1000.0 / ticks,
        delivered,
        items_per_tick: delivered as f64 / ticks,
        ns_per_item: if delivered > 0 {
            elapsed.as_nanos() as f64 / delivered as f64
        } else {
            f64::NAN
        },
        event_wakes_per_tick: (m.belts_event_wakes - metrics_before.belts_event_wakes) as f64
            / ticks,
        timed_wakes_per_tick: (m.belts_timed_wakes - metrics_before.belts_timed_wakes) as f64
            / ticks,
        components_per_tick: (m.components_executed - metrics_before.components_executed) as f64
            / ticks,
        router_no_work_per_tick: (m.routers_no_work - metrics_before.routers_no_work) as f64
            / ticks,
    }
}

fn main() {
    let cfg = parse_args();

    eprintln!("Router Wake-Handshake Benchmark");
    eprintln!("===============================");
    eprintln!(
        "chains={} length={} ticks={} threads={} belt_len={} warmup={}",
        cfg.num_chains, cfg.chain_length, cfg.num_ticks, cfg.threads, cfg.belt_len, WARMUP_TICKS
    );
    eprintln!();

    let mut results = Vec::new();
    for &mode in &cfg.modes {
        eprintln!("running {} ...", mode.name());
        results.push(run_mode(mode, &cfg));
    }

    eprintln!();
    eprintln!(
        "{:<14} {:>9} {:>10} {:>9} {:>10} {:>9} {:>9} {:>9} {:>8}",
        "mode",
        "ms/tick",
        "delivered",
        "items/t",
        "ns/item",
        "evwake/t",
        "tmwake/t",
        "comp/t",
        "Rnowork/t"
    );
    for r in &results {
        eprintln!(
            "{:<14} {:>9.4} {:>10} {:>9.3} {:>10.0} {:>9.1} {:>9.1} {:>9.1} {:>8.1}",
            r.mode.name(),
            r.ms_per_tick,
            r.delivered,
            r.items_per_tick,
            r.ns_per_item,
            r.event_wakes_per_tick,
            r.timed_wakes_per_tick,
            r.components_per_tick,
            r.router_no_work_per_tick,
        );
    }

    // Machine-readable summary for collection scripts.
    for r in &results {
        println!(
            "CSV,{},{},{},{},{},{},{:.4},{},{:.3},{:.0},{:.1},{:.1},{:.1},{:.1}",
            r.mode.name(),
            cfg.belt_len,
            cfg.num_chains,
            cfg.chain_length,
            cfg.num_ticks,
            cfg.threads,
            r.ms_per_tick,
            r.delivered,
            r.items_per_tick,
            r.ns_per_item,
            r.event_wakes_per_tick,
            r.timed_wakes_per_tick,
            r.components_per_tick,
            r.router_no_work_per_tick,
        );
    }
}
