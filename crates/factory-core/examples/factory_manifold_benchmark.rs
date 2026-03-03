//! Factory manifold benchmark.
//!
//! Models a large-scale production chain using the manifold router pattern:
//! one dedicated router per factory port (RR-only). This enables self-balancing
//! — when a factory's buffer is full, items flow past it to the next one.
//!
//! ## Production Chain
//!
//! ```text
//! Seg 0 Row 0: Sources  →  ITEM_1 (×4) ──drone──► Seg 1: ITEM_1 → ITEM_C ──drone──► Seg 3
//!                       →  ITEM_2 (×2) ──┐
//! Seg 0 Row 1: ITEM_2 → ITEM_B ──drone──► Seg 2: ITEM_B → ITEM_D ──drone──► Seg 3
//!
//! Seg 3: ITEM_C + ITEM_D → ITEM_E ──drone──► Seg 4 → Seg 5 → Seg 6 (linear)
//! Seg 7 Row 8: ITEM_H → ITEM_I
//! Seg 7 Row 9: ITEM_I → FINAL_ITEM → end storage
//! ```
//!
//! ## Manifold Pattern
//!
//! For N factories with one shared supply storage and one shared collection storage:
//!
//! **Splitter chain** (fan-out, one router per factory input):
//! ```text
//! supply ──► R_0 ──rr──► factory_0
//!             └──rr──► R_1 ──rr──► factory_1
//!                        └──rr──► R_2 ──rr──► factory_2
//!                                  └──rr──► ...
//! ```
//!
//! **Merger chain** (fan-in, one router per factory output):
//! ```text
//! factory_0 ──rr──► M_0 ──rr──► M_1 ──rr──► ... ──rr──► collection
//!                    factory_1 ──rr──┘  factory_2 ──rr──┘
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
use factory_core::world::World;
use factory_core::world::mutation::{BeltEndpointRef, PendingEdgeSpec, StationSpec};
use factory_types::{
    BeltDistance, BeltSpeed, Coordinates, DroneNetworkId, ItemType, PowerNetworkId, PowerNodeId,
    SegmentId, SegmentLocalStationId, SlotLimitConfigId, StationRef, StationSlotId, StorageId,
    StorageRef,
};

// =============================================================================
// Item Types
// =============================================================================

const ITEM_1: ItemType = 1; // Raw material main (×4 per cycle from Row 0)
const ITEM_2: ItemType = 2; // Raw material byproduct (×2 per cycle from Row 0)
const ITEM_B: ItemType = 3; // Processed byproduct (ITEM_2 → ITEM_B)
const ITEM_C: ItemType = 4; // From ITEM_1 (Seg 1)
const ITEM_D: ItemType = 5; // From ITEM_B (Seg 2)
const ITEM_E: ItemType = 6; // From ITEM_C + ITEM_D (Seg 3)
const ITEM_F: ItemType = 7; // From ITEM_E (Seg 4)
const ITEM_G: ItemType = 8; // From ITEM_F (Seg 5)
const ITEM_H: ItemType = 9; // From ITEM_G (Seg 6)
const ITEM_I: ItemType = 10; // From ITEM_H (Seg 7 Row 8)
const FINAL_ITEM: ItemType = 11; // From ITEM_I (Seg 7 Row 9)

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
const STATION_ENERGY: u64 = 50_000;
const STATION_CHARGE: u64 = 2_000;

// Factories per row at full scale (scale_divisor=1).
// Single-row segments reach 1000 machines; dual-row segments (Segs 0 and 7) reach 2000.
const FACTORIES_PER_ROW_FULL: usize = 1000;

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
    eprintln!("    -s, --scale <N>    Scale divisor (default: 10, 1=full ~1000 factories)");
    eprintln!("    -t, --ticks <N>    Simulation duration in ticks (default: 1000)");
    eprintln!("    -j, --threads <N>  Worker threads (default: 4)");
    eprintln!("    -h, --help         Print help");
    eprintln!();
    eprintln!("MANIFOLD PATTERN:");
    eprintln!("    One dedicated router per factory port (RR-only).");
    eprintln!("    Self-balancing: blocked factories are bypassed automatically.");
}

fn scaled(base: usize, divisor: usize) -> usize {
    (base / divisor).max(1)
}

// =============================================================================
// Manifold Edge Helpers
// =============================================================================

/// Builds edges for an input splitter chain: supply_storage → N factory input ports.
///
/// Router indices: `router_offset`..`router_offset+N`.
///
/// For N=1: storage → R_0 (1 rr_in) → factory (1 rr_out). Simple pass-through.
/// For N>1: each router R_i has 1 rr_in and up to 2 rr_outs (factory + next router).
fn splitter_chain_edges(
    factory_start: usize,
    factory_port: usize,
    n: usize,
    supply_storage_idx: usize,
    router_offset: usize,
    belt_len: BeltDistance,
    belt_spd: BeltSpeed,
) -> Vec<EdgeSpec> {
    if n == 0 {
        return vec![];
    }
    let rr = RouterPortKind::RoundRobin;
    let mut edges = Vec::with_capacity(2 * n);

    // supply_storage → R_0 rr_in
    edges.push(
        EdgeSpec::to_router(Endpoint::storage(supply_storage_idx), router_offset, rr)
            .with_belt(belt_len, belt_spd),
    );
    // R_0 rr_out → factory_0
    edges.push(
        EdgeSpec::from_router(
            router_offset,
            rr,
            Endpoint::factory_port(factory_start, factory_port),
        )
        .with_belt(belt_len, belt_spd),
    );
    // For each subsequent factory: R_i rr_out → R_{i+1} rr_in, R_{i+1} rr_out → factory_{i+1}
    for i in 0..n - 1 {
        edges.push(
            EdgeSpec::router_to_router(router_offset + i, rr, router_offset + i + 1, rr)
                .with_belt(belt_len, belt_spd),
        );
        edges.push(
            EdgeSpec::from_router(
                router_offset + i + 1,
                rr,
                Endpoint::factory_port(factory_start + i + 1, factory_port),
            )
            .with_belt(belt_len, belt_spd),
        );
    }
    edges
}

/// Builds edges for an output merger chain: N factory output ports → collection_storage.
///
/// Router indices: `router_offset`..`router_offset+N`.
///
/// For N=1: factory → M_0 (1 rr_in) → storage (1 rr_out). Simple pass-through.
/// For N>1: M_0 has 1 rr_in; M_1..M_{N-1} each have 2 rr_ins (chain + factory).
fn merger_chain_edges(
    factory_start: usize,
    factory_port: usize,
    n: usize,
    collection_storage_idx: usize,
    router_offset: usize,
    belt_len: BeltDistance,
    belt_spd: BeltSpeed,
) -> Vec<EdgeSpec> {
    if n == 0 {
        return vec![];
    }
    let rr = RouterPortKind::RoundRobin;
    let mut edges = Vec::with_capacity(2 * n);

    // factory_0 → M_0 rr_in
    edges.push(
        EdgeSpec::to_router(
            Endpoint::factory_port(factory_start, factory_port),
            router_offset,
            rr,
        )
        .with_belt(belt_len, belt_spd),
    );
    // For each subsequent factory: M_i rr_out → M_{i+1} rr_in, factory_{i+1} → M_{i+1} rr_in
    for i in 0..n - 1 {
        edges.push(
            EdgeSpec::router_to_router(router_offset + i, rr, router_offset + i + 1, rr)
                .with_belt(belt_len, belt_spd),
        );
        edges.push(
            EdgeSpec::to_router(
                Endpoint::factory_port(factory_start + i + 1, factory_port),
                router_offset + i + 1,
                rr,
            )
            .with_belt(belt_len, belt_spd),
        );
    }
    // M_{N-1} rr_out → collection_storage
    edges.push(
        EdgeSpec::from_router(
            router_offset + n - 1,
            rr,
            Endpoint::storage(collection_storage_idx),
        )
        .with_belt(belt_len, belt_spd),
    );
    edges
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

/// Builds Segment 0: dual-row source + byproduct processor.
///
/// - Row 0 (factories 0..N): sources, 2 output ports (ITEM_1×4, ITEM_2×2)
/// - Row 1 (factories N..2N): processors (ITEM_2×2 → ITEM_B×1)
///
/// Storages:
///   0 = ITEM_1 collection (exported via drone to Seg 1)
///   1 = ITEM_2 intermediate (shared between Row 0 merger and Row 1 splitter)
///   2 = ITEM_B collection (exported via drone to Seg 2)
fn build_segment_0(
    n: usize,
    power_node: PowerNodeId,
    cfg: SlotLimitConfigId,
    world: &World,
) -> Segment0Layout {
    let mut builder = SegmentBuilder::new()
        // Row 0: N source factories with 2 outputs (ITEM_1 @ stack 4, ITEM_2 @ stack 2)
        .factories(
            n,
            FactoryBuilder::processor(vec![], vec![(ITEM_1, 4), (ITEM_2, 2)], CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Row 1: N processors (ITEM_2×2 → ITEM_B×1)
        .factories(
            n,
            FactoryBuilder::processor(vec![(ITEM_2, 2)], vec![(ITEM_B, 1)], CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Storage 0: ITEM_1 supply (for drone export)
        .storage(200_000, cfg)
        // Storage 1: ITEM_2 intermediate (Row 0 output → Row 1 input)
        .storage(200_000, cfg)
        // Storage 2: ITEM_B supply (for drone export)
        .storage(200_000, cfg);

    // Row 0, port 0 (ITEM_1): merger chain → storage 0 (routers 0..N-1)
    let edges = merger_chain_edges(0, 0, n, 0, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 0, port 1 (ITEM_2): merger chain → storage 1 (routers N..2N-1)
    let edges = merger_chain_edges(0, 1, n, 1, n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 1 input (ITEM_2 from storage 1): splitter chain (routers 2N..3N-1)
    let edges = splitter_chain_edges(n, 0, n, 1, 2 * n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 1 output (ITEM_B): merger chain → storage 2 (routers 3N..4N-1)
    let edges = merger_chain_edges(n, 0, n, 2, 3 * n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_with_world(world);
    Segment0Layout { segment }
}

struct Segment0Layout {
    segment: factory_core::world::Segment,
}

/// Builds a simple single-row processor segment with manifold routing.
///
/// Storages:
///   `demand_storage_idx` = demand storage (receives items from drone)
///   `supply_storage_idx` = supply storage (produced items exported via drone)
///
/// Returns the Segment and the storage indices for drone station setup.
#[allow(clippy::too_many_arguments)]
fn build_single_row_segment(
    n: usize,
    input_item: ItemType,
    input_qty: u16,
    output_item: ItemType,
    output_qty: u16,
    power_node: PowerNodeId,
    cfg: SlotLimitConfigId,
    world: &World,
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

    // Input splitter chain: storage 0 → factories (routers 0..N-1)
    let edges = splitter_chain_edges(0, 0, n, 0, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Output merger chain: factories → storage 1 (routers N..2N-1)
    let edges = merger_chain_edges(0, 0, n, 1, n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_with_world(world);
    SimpleSegmentLayout { segment }
}

struct SimpleSegmentLayout {
    segment: factory_core::world::Segment,
}

/// Builds Segment 3: dual-input processor (ITEM_C + ITEM_D → ITEM_E).
///
/// Storages:
///   0 = ITEM_C demand (from Seg 1 drone)
///   1 = ITEM_D demand (from Seg 2 drone)
///   2 = ITEM_E supply (exported via drone to Seg 4)
fn build_dual_input_segment(
    n: usize,
    power_node: PowerNodeId,
    cfg: SlotLimitConfigId,
    world: &World,
) -> DualInputLayout {
    let mut builder = SegmentBuilder::new()
        // N processors: ITEM_C + ITEM_D → ITEM_E
        .factories(
            n,
            FactoryBuilder::processor(
                vec![(ITEM_C, 1), (ITEM_D, 1)],
                vec![(ITEM_E, 1)],
                CYCLE_TICKS,
            )
            .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Storage 0: ITEM_C demand
        .storage(200_000, cfg)
        // Storage 1: ITEM_D demand
        .storage(200_000, cfg)
        // Storage 2: ITEM_E supply
        .storage(200_000, cfg);

    // ITEM_C splitter chain: storage 0 → factory port 0 (routers 0..N-1)
    let edges = splitter_chain_edges(0, 0, n, 0, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // ITEM_D splitter chain: storage 1 → factory port 1 (routers N..2N-1)
    let edges = splitter_chain_edges(0, 1, n, 1, n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // ITEM_E merger chain: factory port 0 → storage 2 (routers 2N..3N-1)
    let edges = merger_chain_edges(0, 0, n, 2, 2 * n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_with_world(world);
    DualInputLayout { segment }
}

struct DualInputLayout {
    segment: factory_core::world::Segment,
}

/// Builds Segment 7: dual-row terminal segment (ITEM_H → ITEM_I → FINAL_ITEM).
///
/// Storages:
///   0 = ITEM_H demand (receives via drone from Seg 6)
///   1 = ITEM_I intermediate
///   2 = FINAL_ITEM collection (end of chain)
fn build_segment_7(
    n: usize,
    power_node: PowerNodeId,
    cfg: SlotLimitConfigId,
    world: &World,
) -> Seg7Layout {
    let mut builder = SegmentBuilder::new()
        // Row 8: ITEM_H → ITEM_I
        .factories(
            n,
            FactoryBuilder::processor(vec![(ITEM_H, 1)], vec![(ITEM_I, 1)], CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Row 9: ITEM_I → FINAL_ITEM
        .factories(
            n,
            FactoryBuilder::processor(vec![(ITEM_I, 1)], vec![(FINAL_ITEM, 1)], CYCLE_TICKS)
                .with_power_consumer(power_node, ENERGY_PER_TICK),
        )
        // Storage 0: ITEM_H demand
        .storage(200_000, cfg)
        // Storage 1: ITEM_I intermediate
        .storage(200_000, cfg)
        // Storage 2: FINAL_ITEM collection
        .storage(200_000, cfg);

    // Row 8 input: storage 0 → factories (routers 0..N-1)
    let edges = splitter_chain_edges(0, 0, n, 0, 0, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 8 output: factories → storage 1 (routers N..2N-1)
    let edges = merger_chain_edges(0, 0, n, 1, n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 9 input: storage 1 → factories N..2N-1 (routers 2N..3N-1)
    let edges = splitter_chain_edges(n, 0, n, 1, 2 * n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    // Row 9 output: factories N..2N-1 → storage 2 (routers 3N..4N-1)
    let edges = merger_chain_edges(n, 0, n, 2, 3 * n, INTER_BELT_LEN, BELT_SPEED);
    builder = apply_edges(builder, edges);

    let segment = builder.build_with_world(world);
    Seg7Layout { segment }
}

struct Seg7Layout {
    segment: factory_core::world::Segment,
}

// =============================================================================
// Drone Station Helpers
// =============================================================================

/// Adds a supply station connected to `collection_storage_idx` via belt.
///
/// Belt: collection_storage → supply_slot (items flow out via drone).
/// Returns the local station index (0-based, sequential per segment).
fn add_supply_station(
    world: &mut World,
    seg_id: SegmentId,
    item: ItemType,
    collection_storage_id: StorageId,
    drone_net: DroneNetworkId,
    power_net: Option<PowerNetworkId>,
    coords: Coordinates,
) -> SegmentLocalStationId {
    let result = world
        .mutate_segment(seg_id, |m| {
            let station = m.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(item, STATION_CAPACITY, true)],
                    SlotLimitConfigId(0),
                )
                .with_drones(STATION_DRONES)
                .with_energy_buffer_capacity(STATION_ENERGY)
                .with_charge_rate(STATION_CHARGE),
                coordinates: coords,
                network_id: drone_net,
                power_network_id: power_net,
            });

            // Belt: collection_storage → supply station slot
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::storage(collection_storage_id),
                to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                belt_length: SUPPLY_BELT_LEN,
                belt_speed: BELT_SPEED,
            });
        })
        .expect("mutate_segment should succeed")
        .expect("mutation should commit");

    *result.station_id_map.values().next().unwrap()
}

/// Adds a demand station connected to `demand_storage_idx` via belt.
///
/// Belt: demand_slot → demand_storage (delivered items flow in from drone).
/// Returns the local station index.
fn add_demand_station(
    world: &mut World,
    seg_id: SegmentId,
    item: ItemType,
    demand_storage_id: StorageId,
    drone_net: DroneNetworkId,
    power_net: Option<PowerNetworkId>,
    coords: Coordinates,
) -> SegmentLocalStationId {
    let result = world
        .mutate_segment(seg_id, |m| {
            let station = m.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::demand(item, STATION_CAPACITY)],
                    SlotLimitConfigId(0),
                )
                .with_drones(STATION_DRONES)
                .with_energy_buffer_capacity(STATION_ENERGY)
                .with_charge_rate(STATION_CHARGE),
                coordinates: coords,
                network_id: drone_net,
                power_network_id: power_net,
            });

            // Belt: demand station slot → demand_storage
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                to: BeltEndpointRef::storage(demand_storage_id),
                belt_length: SUPPLY_BELT_LEN,
                belt_speed: BELT_SPEED,
            });
        })
        .expect("mutate_segment should succeed")
        .expect("mutation should commit");

    *result.station_id_map.values().next().unwrap()
}

/// Pre-seeds a supply station with initial items to bootstrap the pipeline.
fn seed_supply_station(
    world: &mut World,
    seg_id: SegmentId,
    station_local: SegmentLocalStationId,
    count: u16,
) {
    let station_ref = StationRef {
        segment: seg_id,
        local: station_local,
    };
    world.station_slot_add_items(station_ref, StationSlotId(0), count);
}

/// Pre-seeds a demand storage with items to bootstrap production without waiting for drones.
fn seed_demand_storage(
    world: &mut World,
    seg_id: SegmentId,
    storage_id: StorageId,
    item: ItemType,
    count: u16,
) {
    world
        .storage_push_stacks(
            StorageRef::new(seg_id, storage_id),
            &[Stack::new(item, count)],
        )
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

    // Segment counts:
    // Seg 0: 2 rows × N = 2N factories
    // Segs 1,2: 1 row × N each
    // Seg 3: 1 row × N (dual-input)
    // Segs 4,5,6: 1 row × N each
    // Seg 7: 2 rows × N = 2N factories
    let total_factories = 2 * n + n + n + n + n + n + n + 2 * n; // = 10 * n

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
    eprintln!("Manifold: one router per factory port (RR-only, self-balancing)");
    eprintln!();

    // Build world
    let mut world = World::new_with_threads(config.thread_count);
    // All factory outputs emit in stacks of 4 per belt trip.
    // Processors producing fewer items (e.g. 1/cycle) are unaffected — they emit
    // whatever is available, up to this limit.
    world.set_stack_size_config(StackSizeConfig::new(4));
    let drone_net = world.add_drone_network();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power networks (one per segment)
    let mut power_nodes: Vec<PowerNodeId> = Vec::new();
    let mut power_nets: Vec<PowerNetworkId> = Vec::new();
    for _ in 0..8 {
        let node = world.add_power_node();
        let net = world.network_for_node(node).unwrap();
        // Generous power budget (factories run at full speed)
        world
            .add_passive_generator(net, (n as u64) * ENERGY_PER_TICK * 20)
            .unwrap();
        power_nodes.push(node);
        power_nets.push(net);
    }

    // =========================================================================
    // Build and add all segments
    // =========================================================================

    // Segment 0: Row 0 (sources, 2 outputs) + Row 1 (ITEM_2 → ITEM_B)
    let seg0_layout = build_segment_0(n, power_nodes[0], cfg, &world);
    let seg0_id = world.add_segment(seg0_layout.segment).unwrap();

    // Segment 1: ITEM_1 → ITEM_C
    let seg1_layout =
        build_single_row_segment(n, ITEM_1, 4, ITEM_C, 1, power_nodes[1], cfg, &world);
    let seg1_id = world.add_segment(seg1_layout.segment).unwrap();

    // Segment 2: ITEM_B → ITEM_D
    let seg2_layout =
        build_single_row_segment(n, ITEM_B, 1, ITEM_D, 1, power_nodes[2], cfg, &world);
    let seg2_id = world.add_segment(seg2_layout.segment).unwrap();

    // Segment 3: ITEM_C + ITEM_D → ITEM_E
    let seg3_layout = build_dual_input_segment(n, power_nodes[3], cfg, &world);
    let seg3_id = world.add_segment(seg3_layout.segment).unwrap();

    // Segments 4-6: linear pass-through (ITEM_E→F, F→G, G→H)
    let seg4_layout =
        build_single_row_segment(n, ITEM_E, 1, ITEM_F, 1, power_nodes[4], cfg, &world);
    let seg4_id = world.add_segment(seg4_layout.segment).unwrap();

    let seg5_layout =
        build_single_row_segment(n, ITEM_F, 1, ITEM_G, 1, power_nodes[5], cfg, &world);
    let seg5_id = world.add_segment(seg5_layout.segment).unwrap();

    let seg6_layout =
        build_single_row_segment(n, ITEM_G, 1, ITEM_H, 1, power_nodes[6], cfg, &world);
    let seg6_id = world.add_segment(seg6_layout.segment).unwrap();

    // Segment 7: ITEM_H → ITEM_I → FINAL_ITEM
    let seg7_layout = build_segment_7(n, power_nodes[7], cfg, &world);
    let seg7_id = world.add_segment(seg7_layout.segment).unwrap();

    eprintln!("All 8 segments built and added to world.");

    // =========================================================================
    // Add drone stations (connected to supply/demand storages via belts)
    // =========================================================================
    // Each station coord is at x = seg_idx × 300 to distinguish stations in the network.

    // --- Segment 0: exports ITEM_1 (storage 0) and ITEM_B (storage 2) ---
    let seg0_supply_item1 = add_supply_station(
        &mut world,
        seg0_id,
        ITEM_1,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[0]),
        Coordinates::new(0.0, 0.0),
    );
    let seg0_supply_itemb = add_supply_station(
        &mut world,
        seg0_id,
        ITEM_B,
        StorageId::new(2, 0),
        drone_net,
        Some(power_nets[0]),
        Coordinates::new(10.0, 0.0),
    );

    // --- Segment 1: imports ITEM_1 (storage 0), exports ITEM_C (storage 1) ---
    let _seg1_demand_item1 = add_demand_station(
        &mut world,
        seg1_id,
        ITEM_1,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[1]),
        Coordinates::new(300.0, 0.0),
    );
    let _seg1_supply_itemc = add_supply_station(
        &mut world,
        seg1_id,
        ITEM_C,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[1]),
        Coordinates::new(310.0, 0.0),
    );

    // --- Segment 2: imports ITEM_B (storage 0), exports ITEM_D (storage 1) ---
    let _seg2_demand_itemb = add_demand_station(
        &mut world,
        seg2_id,
        ITEM_B,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[2]),
        Coordinates::new(600.0, 0.0),
    );
    let _seg2_supply_itemd = add_supply_station(
        &mut world,
        seg2_id,
        ITEM_D,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[2]),
        Coordinates::new(610.0, 0.0),
    );

    // --- Segment 3: imports ITEM_C (storage 0) + ITEM_D (storage 1), exports ITEM_E (storage 2) ---
    let _seg3_demand_itemc = add_demand_station(
        &mut world,
        seg3_id,
        ITEM_C,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[3]),
        Coordinates::new(900.0, 0.0),
    );
    let _seg3_demand_itemd = add_demand_station(
        &mut world,
        seg3_id,
        ITEM_D,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[3]),
        Coordinates::new(910.0, 0.0),
    );
    let _seg3_supply_iteme = add_supply_station(
        &mut world,
        seg3_id,
        ITEM_E,
        StorageId::new(2, 0),
        drone_net,
        Some(power_nets[3]),
        Coordinates::new(920.0, 0.0),
    );

    // --- Segments 4-6: simple import/export ---
    let _seg4_demand = add_demand_station(
        &mut world,
        seg4_id,
        ITEM_E,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[4]),
        Coordinates::new(1200.0, 0.0),
    );
    let _seg4_supply = add_supply_station(
        &mut world,
        seg4_id,
        ITEM_F,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[4]),
        Coordinates::new(1210.0, 0.0),
    );

    let _seg5_demand = add_demand_station(
        &mut world,
        seg5_id,
        ITEM_F,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[5]),
        Coordinates::new(1500.0, 0.0),
    );
    let _seg5_supply = add_supply_station(
        &mut world,
        seg5_id,
        ITEM_G,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[5]),
        Coordinates::new(1510.0, 0.0),
    );

    let _seg6_demand = add_demand_station(
        &mut world,
        seg6_id,
        ITEM_G,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[6]),
        Coordinates::new(1800.0, 0.0),
    );
    let _seg6_supply = add_supply_station(
        &mut world,
        seg6_id,
        ITEM_H,
        StorageId::new(1, 0),
        drone_net,
        Some(power_nets[6]),
        Coordinates::new(1810.0, 0.0),
    );

    // --- Segment 7: imports ITEM_H (storage 0), no export ---
    let _seg7_demand = add_demand_station(
        &mut world,
        seg7_id,
        ITEM_H,
        StorageId::new(0, 0),
        drone_net,
        Some(power_nets[7]),
        Coordinates::new(2100.0, 0.0),
    );

    eprintln!("Drone stations connected.");

    // =========================================================================
    // Bootstrap: pre-seed supply stations and demand storages
    // =========================================================================
    // Pre-seed Seg 0 supply stations with initial ITEM_1 and ITEM_B so drones
    // can start delivering immediately without waiting for cold-start production.
    let bootstrap_count = (n as u16).saturating_mul(50).min(STATION_CAPACITY);

    seed_supply_station(&mut world, seg0_id, seg0_supply_item1, bootstrap_count);
    seed_supply_station(&mut world, seg0_id, seg0_supply_itemb, bootstrap_count);

    // Pre-seed all demand storages with initial items so factories start immediately.
    // This avoids a multi-segment cold-start delay.
    let storage_bootstrap = (n as u16).saturating_mul(20);

    seed_demand_storage(
        &mut world,
        seg1_id,
        StorageId::new(0, 0),
        ITEM_1,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg2_id,
        StorageId::new(0, 0),
        ITEM_B,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg3_id,
        StorageId::new(0, 0),
        ITEM_C,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg3_id,
        StorageId::new(1, 0),
        ITEM_D,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg4_id,
        StorageId::new(0, 0),
        ITEM_E,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg5_id,
        StorageId::new(0, 0),
        ITEM_F,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg6_id,
        StorageId::new(0, 0),
        ITEM_G,
        storage_bootstrap,
    );
    seed_demand_storage(
        &mut world,
        seg7_id,
        StorageId::new(0, 0),
        ITEM_H,
        storage_bootstrap,
    );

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
        world.run();
    }

    let elapsed = start.elapsed();

    // =========================================================================
    // Collect stats
    // =========================================================================

    // Count final items in all terminal storages
    let final_items = world
        .storage_item_count(StorageRef::new(seg7_id, StorageId::new(2, 0)))
        .unwrap_or(0);

    // Count items in transit across all segments
    let mut items_in_transit: u32 = 0;
    for &seg_id in &all_seg_ids {
        if let Some(seg) = world.segment(seg_id) {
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

    print_batch_metrics(&world, &all_seg_ids);

    eprintln!();
    eprintln!("Trace: factory_manifold_benchmark.json");
    eprintln!("View:  chrome://tracing or https://ui.perfetto.dev");
}
