//! Substrate-bucket allocation microbenchmark.
//!
//! Quantifies the allocation saving of the per-segment substrate
//! bucket in `SpatialSim::enqueue_outputs` carrying
//! `(Ticks, EffectKind, usize)` (a `usize` index into
//! `outputs.flights` — the production layout) instead of
//! `(Ticks, EffectKind, FlightInfo)` (a full `FlightInfo` copied by
//! value, 3 copies/flight).
//!
//! This is a true *micro*benchmark: it isolates only the bucket data
//! structure. It reconstructs the bucket the same way
//! `SpatialSim::collect_flight_events` does — three pushes per flight
//! (`EnergyWithdraw` + `Withdraw` on the supplier segment, `Deposit` on
//! the demander segment) keyed by target segment — and builds it BOTH
//! ways at a representative scale, under a counting global allocator, so
//! the per-tick transient-allocation delta is measured directly rather
//! than estimated. The downstream `core_effect_for` construction (which
//! happens later inside the per-segment lock) is identical for both
//! layouts, so it is intentionally excluded from the comparison.
//!
//! ## Usage
//!
//! ```bash
//! cargo run --release --example drone_bucket_alloc_benchmark -- --flights 1000 --segments 16
//! ```
//!
//! Default scale (`--flights 1000`) is the K=1000 flights/tick reference
//! load (~336 KB/tick by-value vs the index bucket).

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::env;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use factory_core::drone::effect::EffectKind;
use factory_drone::{FlightDirection, FlightInfo};
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    StationId, StationRef, StationSlotId, Ticks, TransportMode,
};

// =============================================================================
// Counting global allocator
// =============================================================================
//
// Wraps the system allocator and tallies cumulative bytes allocated
// (allocator churn — realloc-inclusive), currently-live bytes, and the
// live-bytes high-water mark. Affects only this example binary.

struct CountingAlloc;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0); // cumulative bytes allocated
static LIVE: AtomicUsize = AtomicUsize::new(0); // currently-live bytes
static PEAK: AtomicUsize = AtomicUsize::new(0); // live-bytes high-water mark

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarding to the system allocator with the caller's layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarding to the system allocator with the caller's layout.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/// Allocation accounting captured around a single build.
#[derive(Clone, Copy)]
struct Measurement {
    /// Resident bytes of the built structure (live delta at completion).
    footprint: usize,
    /// Live-bytes high-water mark during the build (transient peak).
    peak: usize,
    /// Cumulative bytes allocated during the build (realloc-inclusive churn).
    churn: usize,
}

/// Run `build`, returning its allocation accounting plus the result.
///
/// The result is returned (not dropped) so the caller holds it alive while
/// `footprint` is read — the structure's resident size is included.
fn measure<T>(build: impl FnOnce() -> T) -> (Measurement, T) {
    let churn_start = ALLOCATED.load(Ordering::Relaxed);
    let live_start = LIVE.load(Ordering::Relaxed);
    PEAK.store(live_start, Ordering::Relaxed); // reset high-water baseline

    let result = build();

    let churn = ALLOCATED.load(Ordering::Relaxed) - churn_start;
    let footprint = LIVE.load(Ordering::Relaxed) - live_start;
    let peak = PEAK.load(Ordering::Relaxed) - live_start;
    (
        Measurement {
            footprint,
            peak,
            churn,
        },
        result,
    )
}

// =============================================================================
// Synthetic flights (mirrors tests/drone/station_slot_aba.rs::synthetic_flight)
// =============================================================================

const ITEM_A: ItemType = 1;

/// Build `k` cross-segment Push flights spread across a `segments`-long
/// ring (flight `i`: src = seg `i % S`, dst = seg `(i+1) % S`).
fn make_flights(k: usize, segments: usize) -> Vec<FlightInfo> {
    (0..k)
        .map(|i| {
            let src_seg = SegmentId::new((i % segments) as u16, 0);
            let dst_seg = SegmentId::new(((i + 1) % segments) as u16, 0);
            let dispatch_tick: Ticks = (i % 64) as Ticks;
            FlightInfo {
                flight_id: FlightId(i as u32),
                request_id: RequestId::from_segment(src_seg, i as u32),
                network_id: DroneNetworkId(0),
                src: StationRef::new(src_seg, StationId::new(0)),
                dst: StationRef::new(dst_seg, StationId::new(0)),
                direction: FlightDirection::Push,
                transport_mode: TransportMode::Local,
                item_type: ITEM_A,
                quantity: 1,
                src_slot: StationSlotId(0),
                dst_slot: StationSlotId(0),
                src_pos: GlobalPosition::at_origin(0, 0),
                dst_pos: GlobalPosition::at_origin(100, 0),
                energy_cost: 10,
                dispatch_tick,
                dst_arrival_tick: dispatch_tick + 4,
                return_tick: dispatch_tick + 6,
                power_source: PowerBufferId::NONE,
                power_source_generation: PowerBufferGeneration::ZERO,
            }
        })
        .collect()
}

// =============================================================================
// The two bucket builders (faithful to collect_flight_events' 3 pushes)
// =============================================================================

/// By-value bucket: `FlightInfo` carried by value (3 copies/flight).
/// The rejected layout, kept here only as the comparison baseline.
fn build_by_value(
    flights: &[FlightInfo],
) -> BTreeMap<SegmentId, Vec<(Ticks, EffectKind, FlightInfo)>> {
    let mut buckets: BTreeMap<SegmentId, Vec<(Ticks, EffectKind, FlightInfo)>> = BTreeMap::new();
    for flight in flights {
        // Push: supplier = src.segment, demander = dst.segment.
        buckets.entry(flight.src.segment).or_default().push((
            flight.dispatch_tick,
            EffectKind::EnergyWithdraw,
            *flight,
        ));
        buckets.entry(flight.src.segment).or_default().push((
            flight.dispatch_tick,
            EffectKind::Withdraw,
            *flight,
        ));
        buckets.entry(flight.dst.segment).or_default().push((
            flight.dst_arrival_tick,
            EffectKind::Deposit,
            *flight,
        ));
    }
    buckets
}

/// By-index bucket: `usize` index into the caller's `flights` slice
/// (the production layout in `SpatialSim::enqueue_outputs`).
fn build_by_index(flights: &[FlightInfo]) -> BTreeMap<SegmentId, Vec<(Ticks, EffectKind, usize)>> {
    let mut buckets: BTreeMap<SegmentId, Vec<(Ticks, EffectKind, usize)>> = BTreeMap::new();
    for (idx, flight) in flights.iter().enumerate() {
        buckets.entry(flight.src.segment).or_default().push((
            flight.dispatch_tick,
            EffectKind::EnergyWithdraw,
            idx,
        ));
        buckets.entry(flight.src.segment).or_default().push((
            flight.dispatch_tick,
            EffectKind::Withdraw,
            idx,
        ));
        buckets.entry(flight.dst.segment).or_default().push((
            flight.dst_arrival_tick,
            EffectKind::Deposit,
            idx,
        ));
    }
    buckets
}

// =============================================================================
// CLI
// =============================================================================

struct Config {
    flights: usize,
    segments: usize,
    reps: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            flights: 1000,
            segments: 16,
            reps: 5,
        }
    }
}

fn parse_args() -> Config {
    let mut cfg = Config::default();
    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--flights" => {
                i += 1;
                cfg.flights = args[i].parse().expect("--flights expects an integer");
            }
            "--segments" => {
                i += 1;
                cfg.segments = args[i].parse().expect("--segments expects an integer");
            }
            "--reps" => {
                i += 1;
                cfg.reps = args[i].parse().expect("--reps expects an integer");
            }
            other => panic!("unknown arg: {other} (use --flights / --segments / --reps)"),
        }
        i += 1;
    }
    assert!(cfg.flights > 0 && cfg.segments > 0 && cfg.reps > 0);
    cfg
}

fn kib(bytes: usize) -> f64 {
    bytes as f64 / 1024.0
}

fn main() {
    let cfg = parse_args();

    // Static per-entry / per-type sizes (independent of scale).
    let old_entry = std::mem::size_of::<(Ticks, EffectKind, FlightInfo)>();
    let new_entry = std::mem::size_of::<(Ticks, EffectKind, usize)>();
    let flight_size = std::mem::size_of::<FlightInfo>();

    println!("=== substrate-bucket allocation microbenchmark ===");
    println!(
        "scale: {} flights/tick across {} segments, {} reps\n",
        cfg.flights, cfg.segments, cfg.reps
    );
    println!("--- static sizes (size_of) ---");
    println!("  FlightInfo                              : {flight_size:>4} B");
    println!("  bucket entry by value (Ticks,Kind,Flight): {old_entry:>4} B   [rejected baseline]");
    println!("  bucket entry by index (Ticks,Kind,usize) : {new_entry:>4} B   [production layout]");
    println!(
        "  per-entry shrink                        : {} B ({:.1}x smaller)\n",
        old_entry - new_entry,
        old_entry as f64 / new_entry as f64
    );

    // The shared source-of-truth flight vec — allocated once, NOT counted
    // against either build (it exists identically in both code paths as
    // `outputs.flights`).
    let flights = make_flights(cfg.flights, cfg.segments);
    let entries = 3 * cfg.flights; // collect_flight_events pushes 3/flight

    // Warm up the allocator / branch predictor once (not measured).
    {
        let warm = black_box(build_by_value(&flights));
        drop(warm);
        let warm = black_box(build_by_index(&flights));
        drop(warm);
    }

    let mut old_m = None;
    let mut new_m = None;
    let mut old_time = f64::MAX;
    let mut new_time = f64::MAX;

    for _ in 0..cfg.reps {
        let t = Instant::now();
        let (m, map) = measure(|| build_by_value(&flights));
        old_time = old_time.min(t.elapsed().as_secs_f64() * 1e6);
        let map = black_box(map);
        drop(map);
        old_m = Some(m); // allocation is deterministic; last rep is representative

        let t = Instant::now();
        let (m, map) = measure(|| build_by_index(&flights));
        new_time = new_time.min(t.elapsed().as_secs_f64() * 1e6);
        let map = black_box(map);
        drop(map);
        new_m = Some(m);
    }

    let old_m = old_m.unwrap();
    let new_m = new_m.unwrap();

    println!("--- measured allocation ({entries} bucket entries) ---");
    println!(
        "  {:<22} {:>12} {:>12} {:>12}",
        "metric", "by-value", "by-index", "saved"
    );
    let row = |label: &str, o: usize, n: usize| {
        println!(
            "  {:<22} {:>9.1} KB {:>9.1} KB {:>9.1} KB",
            label,
            kib(o),
            kib(n),
            kib(o.saturating_sub(n))
        );
    };
    row("footprint (resident)", old_m.footprint, new_m.footprint);
    row("peak live (transient)", old_m.peak, new_m.peak);
    row("churn (cumulative)", old_m.churn, new_m.churn);

    let saved = old_m.footprint.saturating_sub(new_m.footprint);
    let pct = 100.0 * saved as f64 / old_m.footprint as f64;
    println!(
        "\n  footprint reduction: {:.1} KB ({:.1}%), {:.1}x smaller bucket",
        kib(saved),
        pct,
        old_m.footprint as f64 / new_m.footprint as f64
    );
    println!(
        "  per flight         : {:.1} B by-value -> {:.1} B by-index",
        old_m.footprint as f64 / cfg.flights as f64,
        new_m.footprint as f64 / cfg.flights as f64
    );
    println!("  build time (best)  : {old_time:.1} us by-value -> {new_time:.1} us by-index");

    // Per-tick projection at the K=1000 reference scale.
    if cfg.flights != 1000 {
        let scale = 1000.0 / cfg.flights as f64;
        println!(
            "\n  projected @ K=1000 flights/tick: {:.1} KB -> {:.1} KB resident",
            kib(old_m.footprint) * scale,
            kib(new_m.footprint) * scale
        );
    }

    // Self-check: the by-index layout must shrink the bucket. Fail
    // loudly otherwise.
    assert!(
        new_m.footprint < old_m.footprint,
        "regression: by-index bucket ({} B) is not smaller than by-value ({} B)",
        new_m.footprint,
        old_m.footprint
    );
    println!("\nCONFIRMED: by-index bucket is meaningfully smaller.");
}
