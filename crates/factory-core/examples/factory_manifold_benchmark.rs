//! Factory manifold benchmark.
//!
//! Models a large-scale production chain using fan-out/fan-in routing:
//! one shared splitter router per input port (1 rr_in, N rr_outs) distributes
//! supply evenly across N factories; N direct belts collect their outputs.
//!
//! ## Production Chain
//!
//! Each segment has exactly N factories (uniform across all 8 segments).
//! The chain is a simple linear pipeline: each segment feeds exactly the next.
//!
//! ```text
//! Seg 0: Sources → ITEM_1 (×1) ──drone──► Seg 1: ITEM_1 → ITEM_2 ──drone──► Seg 2
//! Seg 2: ITEM_2 → ITEM_3 ──drone──► Seg 3: ITEM_3 → ITEM_4 ──drone──► Seg 4
//! Seg 4: ITEM_4 → ITEM_5 ──drone──► Seg 5: ITEM_5 → ITEM_6 ──drone──► Seg 6
//! Seg 6: ITEM_6 → ITEM_7 ──drone──► Seg 7: ITEM_7 → FINAL_ITEM → end storage
//! ```
//!
//! All segments are balanced at N factories each with 1:1 item ratios.
//!
//! ## Routing Pattern
//!
//! For N factories with one shared supply storage and one shared collection storage:
//!
//! **Fan-out** (1 splitter router, N rr_outs):
//! ```text
//! supply ──► R ──rr──► factory_0
//!              ├──rr──► factory_1
//!              ├──rr──► factory_2
//!              └──rr──► ...
//! ```
//!
//! **Fan-in** (N direct belts, no router):
//! ```text
//! factory_0 ──► collection
//! factory_1 ──► collection
//! factory_2 ──► collection
//! ```
//!
//! ## Usage
//!
//! ```bash
//! cargo run --release --example factory_manifold_benchmark -- --scale 10 --ticks 1000
//! ```
//!
//! Output file: `factory_manifold_benchmark.json`
//!
//! View in Chrome: `chrome://tracing` or <https://ui.perfetto.dev>

use std::env;
use std::time::Instant;

use tracing_chrome::{ChromeLayerBuilder, TraceStyle};
use tracing_subscriber::prelude::*;

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{SlotLimitConfig, Stack, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_core::utils::print_batch_metrics;
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_spatial::{SpatialSim, TransportCostConfig};
use factory_spatial_types::{DroneModeConfig, GlobalPosition};
use factory_types::{
    BeltDistance, BeltSpeed, DroneNetworkId, ItemType, PowerNetworkRef, PowerNodeRef, SegmentId,
    SlotLimitConfigId, StationId, StationSlotId, StorageId, StorageRef,
};

// =============================================================================
// Item Types
// =============================================================================

const ITEM_1: ItemType = 1; // Raw material (×1 per cycle from Seg 0)
const ITEM_2: ItemType = 2; // From ITEM_1 (Seg 1)
const ITEM_3: ItemType = 3; // From ITEM_2 (Seg 2)
const ITEM_4: ItemType = 4; // From ITEM_3 (Seg 3)
const ITEM_5: ItemType = 5; // From ITEM_4 (Seg 4)
const ITEM_6: ItemType = 6; // From ITEM_5 (Seg 5)
const ITEM_7: ItemType = 7; // From ITEM_6 (Seg 6)
const FINAL_ITEM: ItemType = 8; // From ITEM_7 (Seg 7)

// =============================================================================
// Belt and Cycle Constants
// =============================================================================

const CYCLE_TICKS: u16 = 10;
const ENERGY_PER_TICK: u64 = 100;
const BELT_SPEED: BeltSpeed = 128; // Maximum (= ITEM_SIZE)
const INTER_BELT_LEN: BeltDistance = 256; // 2-slot buffer between factories/storages
const SUPPLY_BELT_LEN: BeltDistance = 1280; // 10-slot buffer for supply/demand lanes

// Station configuration
const STATION_CAPACITY: u16 = 2000;
const STATION_DRONES: u16 = 10;
const STATION_ENERGY: u32 = 50_000;
const STATION_CHARGE: u32 = 2_000;

// Factories per segment at full scale (scale_divisor=1).
// All 8 segments have exactly this many factories.
const FACTORIES_PER_ROW_FULL: usize = 100;

// =============================================================================
// CLI Config
// =============================================================================

struct BenchConfig {
    scale_divisor: usize,
    num_ticks: u64,
    thread_count: usize,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            scale_divisor: 10,
            num_ticks: 1000,
            thread_count: 4,
        }
    }
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig::default();
    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--scale" | "-s" => {
                i += 1;
                if i < args.len() {
                    cfg.scale_divisor = args[i].parse().unwrap_or(cfg.scale_divisor).max(1);
                }
            }
            "--ticks" | "-t" => {
                i += 1;
                if i < args.len() {
                    cfg.num_ticks = args[i].parse().unwrap_or(cfg.num_ticks);
                }
            }
            "--threads" | "-j" => {
                i += 1;
                if i < args.len() {
                    cfg.thread_count = args[i].parse().unwrap_or(cfg.thread_count);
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
    cfg
}

fn print_help() {
    eprintln!("Factory Manifold Benchmark");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("    cargo run --release --example factory_manifold_benchmark -- [OPTIONS]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("    -s, --scale <N>    Scale divisor (default: 10, 1=full 800 factories)");
    eprintln!("    -t, --ticks <N>    Simulation duration in ticks (default: 1000)");
    eprintln!("    -j, --threads <N>  Worker threads (default: 4)");
    eprintln!("    -h, --help         Print help");
    eprintln!();
    eprintln!("MANIFOLD PATTERN:");
    eprintln!("    One shared splitter router per segment (1 rr_in, N rr_outs).");
    eprintln!("    Self-balancing: blocked factories are bypassed automatically.");
}

fn scaled(base: usize, divisor: usize) -> usize {
    (base / divisor).max(1)
}

// =============================================================================
// Manifold Edge Helpers
// =============================================================================

/// Builds edges for fan-out distribution: supply_storage → N factory input ports.
///
/// Uses a single splitter router (`router_idx`) with 1 rr_in and N rr_outs.
/// The router visits each factory in round-robin order, delivering `stack_size`
/// items per visit. Self-balancing: blocked factories are skipped automatically.
fn fan_out_edges(
    factory_start: usize,
    factory_port: usize,
    n: usize,
    supply_storage_idx: usize,
    router_idx: usize,
    belt_len: BeltDistance,
    belt_spd: BeltSpeed,
) -> Vec<EdgeSpec> {
    if n == 0 {
        return vec![];
    }
    let rr = RouterPortKind::RoundRobin;
    let mut edges = Vec::with_capacity(n + 1);

    // supply_storage → router rr_in
    edges.push(
        EdgeSpec::to_router(Endpoint::storage(supply_storage_idx), router_idx, rr)
            .with_belt(belt_len, belt_spd),
    );
    // router rr_out → each factory (N outputs)
    for i in 0..n {
        edges.push(
            EdgeSpec::from_router(
                router_idx,
                rr,
                Endpoint::factory_port(factory_start + i, factory_port),
            )
            .with_belt(belt_len, belt_spd),
        );
    }
    edges
}

/// Builds edges for fan-in collection: N factory output ports → collection_storage.
///
/// Each factory has its own direct belt to the shared collection storage.
/// No router needed — storage accepts from multiple belts simultaneously.
fn fan_in_edges(
    factory_start: usize,
    factory_port: usize,
    n: usize,
    collection_storage_idx: usize,
    belt_len: BeltDistance,
    belt_spd: BeltSpeed,
) -> Vec<EdgeSpec> {
    (0..n)
        .map(|i| {
            EdgeSpec::new(
                Endpoint::factory_port(factory_start + i, factory_port),
                Endpoint::storage(collection_storage_idx),
            )
            .with_belt(belt_len, belt_spd)
        })
        .collect()
}

/// Applies a list of edge specs to a SegmentBuilder.
fn apply_edges(mut builder: SegmentBuilder, edges: Vec<EdgeSpec>) -> SegmentBuilder {
    for edge in edges {
        builder = builder.edge(edge);
    }
    builder
}

// =============================================================================
// Segment Builders
// =============================================================================

/// Builds Segment 0: N source factories producing ITEM_1 (×1 per cycle).
///
/// Storages:
///   0 = ITEM_1 supply (exported via drone to Seg 1)
fn build_source_segment(
    n: usize,
    power_node: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
) -> SimpleSegmentLayout {
    let mut builder = SegmentBuilder::new()
        .factories(
            n,
            FactoryBuilder::source(ITEM_1, 1, CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Storage 0: ITEM_1 supply (for drone export)
        .storage(200_000, cfg);

    // Fan-in: each factory → storage 0 (N direct belts, no router)
    let edges = fan_in_edges(0, 0, n, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_for_world(universe, power_node.world);
    SimpleSegmentLayout { segment }
}

/// Builds a simple single-row processor segment with manifold routing.
///
/// Storages:
///   0 = demand storage (receives items from drone)
///   1 = supply storage (produced items exported via drone)
#[allow(clippy::too_many_arguments)]
fn build_single_row_segment(
    n: usize,
    input_item: ItemType,
    input_qty: u16,
    output_item: ItemType,
    output_qty: u16,
    power_node: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
) -> SimpleSegmentLayout {
    let mut builder = SegmentBuilder::new()
        // N processors
        .factories(
            n,
            FactoryBuilder::processor(
                vec![(input_item, input_qty)],
                vec![(output_item, output_qty)],
                CYCLE_TICKS,
            )
            .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Storage 0: demand storage (receives via drone)
        .storage(200_000, cfg)
        // Storage 1: supply storage (exports via drone)
        .storage(200_000, cfg);

    // Fan-out: storage 0 → factories via splitter router 0 (1 rr_in, N rr_outs)
    let edges = fan_out_edges(0, 0, n, 0, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Fan-in: each factory → storage 1 (N direct belts, no router)
    let edges = fan_in_edges(0, 0, n, 1, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_for_world(universe, power_node.world);
    SimpleSegmentLayout { segment }
}

struct SimpleSegmentLayout {
    segment: factory_core::world::Segment,
}

// =============================================================================
// Drone Station Helpers
// =============================================================================

/// Adds a supply station connected to `collection_storage_idx` via belt.
///
/// Belt: collection_storage → supply_slot (items flow out via drone).
/// Returns the local station index (0-based, sequential per segment).
#[allow(clippy::too_many_arguments)]
fn add_supply_station(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    seg_id: SegmentId,
    item: ItemType,
    collection_storage_id: StorageId,
    drone_net: DroneNetworkId,
    power_net: Option<PowerNetworkRef>,
    coords: GlobalPosition,
) -> StationId {
    let power_local = power_net.map(|r| r.local);
    let mut batch = SegmentMutationBatch::new();
    let station = batch.add_station(StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(item, STATION_CAPACITY, true)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(STATION_ENERGY)
        .with_charge_rate(STATION_CHARGE),
        coordinates: coords,
        network_id: drone_net,
        power_network_id: power_local,
        local_drones: DroneModeConfig::new(STATION_DRONES),
        global_drones: DroneModeConfig::default(),
    });
    batch.add_edge(PendingEdgeSpec {
        from: BeltEndpointRef::storage(collection_storage_id),
        to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
        belt_length: SUPPLY_BELT_LEN,
        belt_speed: BELT_SPEED,
    });
    let result = spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .expect("commit_segment_batch_paired should succeed")
        .expect("mutation should commit");

    result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap()
}

/// Adds a demand station connected to `demand_storage_idx` via belt.
///
/// Belt: demand_slot → demand_storage (delivered items flow in from drone).
/// Returns the local station index.
#[allow(clippy::too_many_arguments)]
fn add_demand_station(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    seg_id: SegmentId,
    item: ItemType,
    demand_storage_id: StorageId,
    drone_net: DroneNetworkId,
    power_net: Option<PowerNetworkRef>,
    coords: GlobalPosition,
) -> StationId {
    let power_local = power_net.map(|r| r.local);
    let mut batch = SegmentMutationBatch::new();
    let station = batch.add_station(StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(item, STATION_CAPACITY)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(STATION_ENERGY)
        .with_charge_rate(STATION_CHARGE),
        coordinates: coords,
        network_id: drone_net,
        power_network_id: power_local,
        local_drones: DroneModeConfig::new(STATION_DRONES),
        global_drones: DroneModeConfig::default(),
    });
    batch.add_edge(PendingEdgeSpec {
        from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
        to: BeltEndpointRef::storage(demand_storage_id),
        belt_length: SUPPLY_BELT_LEN,
        belt_speed: BELT_SPEED,
    });
    let result = spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .expect("commit_segment_batch_paired should succeed")
        .expect("mutation should commit");

    result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap()
}

/// Pre-seeds a supply station with initial items to bootstrap the pipeline.
fn seed_supply_station(
    universe: &mut Universe,
    seg_id: SegmentId,
    station_local: StationId,
    count: u16,
) {
    // PR6 dropped the immediate Universe::station_slot_add_items shim;
    // build a queued batch with the new SegmentMutationBatch builder.
    let mut batch = SegmentMutationBatch::new();
    batch.station_slot_add_items(station_local, StationSlotId(0), count);
    universe
        .commit_segment_batch(seg_id, batch)
        .expect("segment exists")
        .expect("station_slot_add_items should succeed");
}

/// Pre-seeds a demand storage with items to bootstrap production without waiting for drones.
fn seed_demand_storage(
    universe: &mut Universe,
    seg_id: SegmentId,
    storage_id: StorageId,
    item: ItemType,
    count: u16,
) {
    // PR4 dropped the immediate Universe::storage_push_stacks shim;
    // build a queued batch with the new SegmentMutationBatch builder.
    let mut batch = SegmentMutationBatch::new();
    batch.storage_push_stacks(storage_id, vec![Stack::new(item, count)]);
    universe
        .commit_segment_batch(seg_id, batch)
        .expect("segment exists")
        .expect("storage_push_stacks should succeed");
}

// =============================================================================
// Main
// =============================================================================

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
        .file("factory_manifold_benchmark.json")
        .include_args(true)
        .trace_style(TraceStyle::Threaded)
        .build();

    tracing_subscriber::registry()
        .with(filter)
        .with(chrome_layer)
        .init();

    let n = scaled(FACTORIES_PER_ROW_FULL, config.scale_divisor);

    // 8 segments × N factories each
    let total_factories = 8 * n;

    eprintln!("Factory Manifold Benchmark");
    eprintln!("==========================");
    eprintln!(
        "Scale:         1/{} ({} factories per row)",
        config.scale_divisor, n
    );
    eprintln!("Total machines: {}", total_factories);
    eprintln!("Ticks:         {}", config.num_ticks);
    eprintln!("Threads:       {}", config.thread_count);
    eprintln!();
    eprintln!("Routing:       1 splitter router (N rr_outs) + N direct output belts");
    eprintln!(
        "Stack size:    {} (N/10 for matched belt throughput)",
        (n / 10).max(1)
    );
    eprintln!("Drone travel:  1 tick one-way (fast benchmark mode)");
    eprintln!();

    // Build universe
    let mut universe = Universe::new_with_threads(config.thread_count);
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());

    // Stack size scales with N so each belt carries enough items per tick to match
    // factory demand. Each segment produces N/10 items/tick; the supply chain must sustain
    // that rate. At N=10: stack_size=1, N=100: 10, N=1000: 100.
    let stack_size = ((n / 10) as u16).max(1);
    universe.set_stack_size_config(StackSizeConfig::new(stack_size));

    // Fast drone transport: 1-tick one-way, no distance scaling.
    // This decouples benchmark throughput from station spacing so efficiency
    // reflects belt/router performance rather than drone travel latency.
    let drone_cost_id = spatial.add_transport_cost_config(TransportCostConfig {
        local_static_energy: 0,
        local_energy_per_distance: 0,
        local_static_ticks: 1,
        local_distance_per_tick: 0,
        global_static_energy: 0,
        global_energy_per_distance: 0,
        global_static_ticks: 1,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    });
    let drone_net = spatial.add_drone_network_with_config(drone_cost_id);
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power networks (one per segment)
    let mut power_nodes: Vec<PowerNodeRef> = Vec::new();
    let mut power_nets: Vec<PowerNetworkRef> = Vec::new();
    for _ in 0..8 {
        let node = factory_types::PowerNodeRef::new(
            world,
            universe.world_mut(world).unwrap().add_power_node(),
        );
        let net = universe.network_for_node(node).unwrap();
        // Generous power budget (factories run at full speed)
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(((n as u64) * ENERGY_PER_TICK * 20) as u32);
        universe
            .world_mut(world)
            .unwrap()
            .attach_passive_generator(pg, node)
            .unwrap();
        power_nodes.push(node);
        power_nets.push(net);
    }

    // =========================================================================
    // Build and add all segments
    // =========================================================================

    // Segment 0: N source factories → ITEM_1 (×1 per cycle)
    let seg0_layout = build_source_segment(n, power_nodes[0], cfg, &universe);
    let seg0_id = spatial
        .add_segment(&mut universe, world, seg0_layout.segment)
        .unwrap();

    // Segments 1-7: linear pass-through chain (each 1:1 processor)
    let seg1_layout =
        build_single_row_segment(n, ITEM_1, 1, ITEM_2, 1, power_nodes[1], cfg, &universe);
    let seg1_id = spatial
        .add_segment(&mut universe, world, seg1_layout.segment)
        .unwrap();

    let seg2_layout =
        build_single_row_segment(n, ITEM_2, 1, ITEM_3, 1, power_nodes[2], cfg, &universe);
    let seg2_id = spatial
        .add_segment(&mut universe, world, seg2_layout.segment)
        .unwrap();

    let seg3_layout =
        build_single_row_segment(n, ITEM_3, 1, ITEM_4, 1, power_nodes[3], cfg, &universe);
    let seg3_id = spatial
        .add_segment(&mut universe, world, seg3_layout.segment)
        .unwrap();

    let seg4_layout =
        build_single_row_segment(n, ITEM_4, 1, ITEM_5, 1, power_nodes[4], cfg, &universe);
    let seg4_id = spatial
        .add_segment(&mut universe, world, seg4_layout.segment)
        .unwrap();

    let seg5_layout =
        build_single_row_segment(n, ITEM_5, 1, ITEM_6, 1, power_nodes[5], cfg, &universe);
    let seg5_id = spatial
        .add_segment(&mut universe, world, seg5_layout.segment)
        .unwrap();

    let seg6_layout =
        build_single_row_segment(n, ITEM_6, 1, ITEM_7, 1, power_nodes[6], cfg, &universe);
    let seg6_id = spatial
        .add_segment(&mut universe, world, seg6_layout.segment)
        .unwrap();

    let seg7_layout =
        build_single_row_segment(n, ITEM_7, 1, FINAL_ITEM, 1, power_nodes[7], cfg, &universe);
    let seg7_id = spatial
        .add_segment(&mut universe, world, seg7_layout.segment)
        .unwrap();

    eprintln!("All 8 segments built and added to universe.");

    // =========================================================================
    // Add drone stations (connected to supply/demand storages via belts)
    // =========================================================================
    // Each station coord is at x = seg_idx × 300 to distinguish stations in the network.

    // --- Segment 0: exports ITEM_1 (storage 0) to Seg 1 ---
    let seg0_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg0_id,
        ITEM_1,
        StorageId::new(0),
        drone_net,
        Some(power_nets[0]),
        GlobalPosition::at_origin(0, 0),
    );

    // --- Segment 1: imports ITEM_1, exports ITEM_2 ---
    let _seg1_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg1_id,
        ITEM_1,
        StorageId::new(0),
        drone_net,
        Some(power_nets[1]),
        GlobalPosition::at_origin(300, 0),
    );
    let _seg1_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg1_id,
        ITEM_2,
        StorageId::new(1),
        drone_net,
        Some(power_nets[1]),
        GlobalPosition::at_origin(310, 0),
    );

    // --- Segment 2: imports ITEM_2, exports ITEM_3 ---
    let _seg2_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg2_id,
        ITEM_2,
        StorageId::new(0),
        drone_net,
        Some(power_nets[2]),
        GlobalPosition::at_origin(600, 0),
    );
    let _seg2_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg2_id,
        ITEM_3,
        StorageId::new(1),
        drone_net,
        Some(power_nets[2]),
        GlobalPosition::at_origin(610, 0),
    );

    // --- Segment 3: imports ITEM_3, exports ITEM_4 ---
    let _seg3_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg3_id,
        ITEM_3,
        StorageId::new(0),
        drone_net,
        Some(power_nets[3]),
        GlobalPosition::at_origin(900, 0),
    );
    let _seg3_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg3_id,
        ITEM_4,
        StorageId::new(1),
        drone_net,
        Some(power_nets[3]),
        GlobalPosition::at_origin(910, 0),
    );

    // --- Segment 4: imports ITEM_4, exports ITEM_5 ---
    let _seg4_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg4_id,
        ITEM_4,
        StorageId::new(0),
        drone_net,
        Some(power_nets[4]),
        GlobalPosition::at_origin(1200, 0),
    );
    let _seg4_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg4_id,
        ITEM_5,
        StorageId::new(1),
        drone_net,
        Some(power_nets[4]),
        GlobalPosition::at_origin(1210, 0),
    );

    // --- Segment 5: imports ITEM_5, exports ITEM_6 ---
    let _seg5_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg5_id,
        ITEM_5,
        StorageId::new(0),
        drone_net,
        Some(power_nets[5]),
        GlobalPosition::at_origin(1500, 0),
    );
    let _seg5_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg5_id,
        ITEM_6,
        StorageId::new(1),
        drone_net,
        Some(power_nets[5]),
        GlobalPosition::at_origin(1510, 0),
    );

    // --- Segment 6: imports ITEM_6, exports ITEM_7 ---
    let _seg6_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg6_id,
        ITEM_6,
        StorageId::new(0),
        drone_net,
        Some(power_nets[6]),
        GlobalPosition::at_origin(1800, 0),
    );
    let _seg6_supply = add_supply_station(
        &mut spatial,
        &mut universe,
        seg6_id,
        ITEM_7,
        StorageId::new(1),
        drone_net,
        Some(power_nets[6]),
        GlobalPosition::at_origin(1810, 0),
    );

    // --- Segment 7: imports ITEM_7 (storage 0), no export ---
    let _seg7_demand = add_demand_station(
        &mut spatial,
        &mut universe,
        seg7_id,
        ITEM_7,
        StorageId::new(0),
        drone_net,
        Some(power_nets[7]),
        GlobalPosition::at_origin(2100, 0),
    );

    eprintln!("Drone stations connected.");

    // =========================================================================
    // Bootstrap: pre-seed supply stations and demand storages
    // =========================================================================
    // Pre-seed Seg 0 supply station so drones can start delivering immediately.
    // 50 items per factory gives ~50 ticks of coverage before Seg 0 self-sustains.
    let bootstrap_count = (n as u16).saturating_mul(50).min(STATION_CAPACITY);

    seed_supply_station(&mut universe, seg0_id, seg0_supply, bootstrap_count);

    // Pre-seed all demand storages with 20 items per factory to cover
    // drone pipeline latency so segments start producing immediately.
    let storage_bootstrap = (n as u16).saturating_mul(20);

    let demand_seeds = [
        (seg1_id, ITEM_1),
        (seg2_id, ITEM_2),
        (seg3_id, ITEM_3),
        (seg4_id, ITEM_4),
        (seg5_id, ITEM_5),
        (seg6_id, ITEM_6),
        (seg7_id, ITEM_7),
    ];
    for (seg_id, item) in demand_seeds {
        seed_demand_storage(
            &mut universe,
            seg_id,
            StorageId::new(0),
            item,
            storage_bootstrap,
        );
    }

    eprintln!("Pipeline bootstrapped with initial items.");
    eprintln!();

    // =========================================================================
    // Run simulation
    // =========================================================================

    let all_seg_ids = [
        seg0_id, seg1_id, seg2_id, seg3_id, seg4_id, seg5_id, seg6_id, seg7_id,
    ];

    eprintln!("Running {} ticks...", config.num_ticks);
    let start = Instant::now();

    for _ in 0..config.num_ticks {
        spatial.tick(&mut universe);
    }

    let elapsed = start.elapsed();

    // =========================================================================
    // Collect stats
    // =========================================================================

    // Count final items in all terminal storages
    let final_items = universe
        .storage_item_count(StorageRef::new(seg7_id, StorageId::new(1)))
        .unwrap_or(0);

    // Count items in transit across all segments
    let mut items_in_transit: u32 = 0;
    for &seg_id in &all_seg_ids {
        if let Some(seg) = universe.segment(seg_id) {
            let guard = seg.lock().unwrap();
            for belt in guard.belts() {
                items_in_transit += belt.item_count() as u32;
            }
        }
    }

    // =========================================================================
    // Print results
    // =========================================================================

    eprintln!("Results:");
    eprintln!("  Final items produced: {}", final_items);
    eprintln!("  Items in transit:     {}", items_in_transit);
    eprintln!();
    eprintln!("Performance:");
    eprintln!("  Elapsed:    {:.2} ms", elapsed.as_secs_f64() * 1000.0);
    eprintln!(
        "  Throughput: {:.1} ticks/sec",
        config.num_ticks as f64 / elapsed.as_secs_f64()
    );
    eprintln!(
        "  Per-tick:   {:.2} ms",
        elapsed.as_secs_f64() * 1000.0 / config.num_ticks as f64
    );

    print_batch_metrics(&universe, &all_seg_ids);

    eprintln!();
    eprintln!("Trace: factory_manifold_benchmark.json");
    eprintln!("View:  chrome://tracing or https://ui.perfetto.dev");
}
